"""Independent Pandas verification script.

Recomputes tumbling-window aggregates, late events, and dead-letter counts
directly from the JSONL replay file in exact replay order (without reusing
TumblingWindowAggregator), and compares them against PostgreSQL.
"""

from __future__ import annotations

import argparse
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd

from iot_pipeline.config import PipelineSettings
from iot_pipeline.db import connect
from iot_pipeline.models import validate_raw_payload


@dataclass(frozen=True)
class ExpectedResults:
    """Independently computed expectations from the replay file."""

    window_aggregates: pd.DataFrame
    late_events_count: int
    dead_letter_count: int
    duplicates_skipped: int


def compute_expected_from_replay(
    replay_file: Path,
    *,
    window_size_seconds: int,
    allowed_lateness_seconds: int,
) -> ExpectedResults:
    """Recompute expected counts and averages using Pandas directly on replay order."""
    lines = [line for line in replay_file.read_text(encoding="utf-8").splitlines() if line.strip()]

    watermark: datetime | None = None
    allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
    seen_event_ids: set[str] = set()

    accepted_rows: list[dict] = []
    late_count = 0
    dead_letter_count = 0
    duplicates_skipped = 0

    for raw_line in lines:
        result = validate_raw_payload(raw_line)
        if result.event is None:
            dead_letter_count += 1
            continue

        ev = result.event
        if ev.event_id in seen_event_ids:
            duplicates_skipped += 1
            continue
        seen_event_ids.add(ev.event_id)

        epoch_s = int(ev.event_time.timestamp())
        start_epoch = (epoch_s // window_size_seconds) * window_size_seconds
        window_start = datetime.fromtimestamp(start_epoch, tz=UTC)
        window_end = window_start + timedelta(seconds=window_size_seconds)

        if watermark is not None and watermark > (window_end + allowed_lateness):
            late_count += 1
            continue

        if watermark is None or ev.event_time > watermark:
            watermark = ev.event_time

        accepted_rows.append(
            {
                "sensor_id": ev.sensor_id,
                "window_start": window_start,
                "window_end": window_end,
                "temperature_c": ev.temperature_c,
            }
        )

    if accepted_rows:
        df = pd.DataFrame(accepted_rows)
        grouped = (
            df.groupby(["sensor_id", "window_start", "window_end"], as_index=False)
            .agg(
                event_count=("temperature_c", "count"),
                temp_sum=("temperature_c", "sum"),
                avg_temperature=("temperature_c", "mean"),
            )
            .sort_values(["sensor_id", "window_start"])
            .reset_index(drop=True)
        )
    else:
        grouped = pd.DataFrame(
            columns=[
                "sensor_id",
                "window_start",
                "window_end",
                "event_count",
                "temp_sum",
                "avg_temperature",
            ]
        )

    return ExpectedResults(
        window_aggregates=grouped,
        late_events_count=late_count,
        dead_letter_count=dead_letter_count,
        duplicates_skipped=duplicates_skipped,
    )


def fetch_actual_from_postgres(dsn: str) -> tuple[pd.DataFrame, int, int]:
    """Load window_aggregates, late_events count, and dead_letter_events count."""
    conn = connect(dsn)
    try:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT sensor_id, window_start, window_end,
                       event_count, temp_sum, avg_temperature
                FROM window_aggregates
                ORDER BY sensor_id, window_start
                """
            )
            rows = cur.fetchall()
            actual_df = pd.DataFrame(
                rows,
                columns=[
                    "sensor_id",
                    "window_start",
                    "window_end",
                    "event_count",
                    "temp_sum",
                    "avg_temperature",
                ],
            )
            if not actual_df.empty:
                actual_df["window_start"] = pd.to_datetime(actual_df["window_start"], utc=True)
                actual_df["window_end"] = pd.to_datetime(actual_df["window_end"], utc=True)

            cur.execute("SELECT COUNT(*) FROM late_events")
            late_count = int(cur.fetchone()[0])

            cur.execute("SELECT COUNT(*) FROM dead_letter_events")
            dead_letter_count = int(cur.fetchone()[0])
    finally:
        conn.close()

    return actual_df, late_count, dead_letter_count


def compare_results(
    expected: ExpectedResults,
    actual_df: pd.DataFrame,
    actual_late_count: int,
    actual_dead_letter_count: int,
    *,
    atol: float = 1e-6,
) -> list[str]:
    """Return a list of human-readable mismatches (empty list means exact match)."""
    mismatches: list[str] = []

    if expected.late_events_count != actual_late_count:
        mismatches.append(
            f"late_events count mismatch: expected={expected.late_events_count}, actual={actual_late_count}"
        )
    if expected.dead_letter_count != actual_dead_letter_count:
        mismatches.append(
            f"dead_letter_events count mismatch: expected={expected.dead_letter_count}, actual={actual_dead_letter_count}"
        )

    exp_df = expected.window_aggregates.sort_values(["sensor_id", "window_start"]).reset_index(
        drop=True
    )
    act_df = actual_df.sort_values(["sensor_id", "window_start"]).reset_index(drop=True)

    if len(exp_df) != len(act_df):
        mismatches.append(
            f"window_aggregates row count mismatch: expected={len(exp_df)}, actual={len(act_df)}"
        )
        return mismatches

    for idx in range(len(exp_df)):
        e = exp_df.iloc[idx]
        a = act_df.iloc[idx]
        if (
            e["sensor_id"] != a["sensor_id"]
            or e["window_start"] != a["window_start"]
            or e["window_end"] != a["window_end"]
            or int(e["event_count"]) != int(a["event_count"])
            or abs(float(e["avg_temperature"]) - float(a["avg_temperature"])) > atol
        ):
            mismatches.append(
                f"row {idx} mismatch: expected=({e['sensor_id']}, {e['window_start']}, "
                f"count={e['event_count']}, avg={e['avg_temperature']:.6f}) vs "
                f"actual=({a['sensor_id']}, {a['window_start']}, "
                f"count={a['event_count']}, avg={a['avg_temperature']:.6f})"
            )
            if len(mismatches) >= 10:
                break

    return mismatches


def main() -> None:
    settings = PipelineSettings.from_env()
    parser = argparse.ArgumentParser(description="Verify PostgreSQL results against Pandas.")
    parser.add_argument("--replay-file", type=Path, default=settings.replay_file)
    args = parser.parse_args()

    expected = compute_expected_from_replay(
        args.replay_file,
        window_size_seconds=settings.window.window_size_seconds,
        allowed_lateness_seconds=settings.window.allowed_lateness_seconds,
    )
    actual_df, actual_late, actual_dead = fetch_actual_from_postgres(settings.postgres_dsn)
    mismatches = compare_results(expected, actual_df, actual_late, actual_dead)

    print(
        f"Expected: windows={len(expected.window_aggregates)}, "
        f"late={expected.late_events_count}, "
        f"dead_letter={expected.dead_letter_count}, "
        f"duplicates_skipped={expected.duplicates_skipped}"
    )
    print(f"Actual:   windows={len(actual_df)}, late={actual_late}, dead_letter={actual_dead}")

    if mismatches:
        print("VERIFICATION FAILED:")
        for item in mismatches:
            print(f"  - {item}")
        raise SystemExit(1)

    print("VERIFICATION PASSED: PostgreSQL matches independent Pandas recomputation exactly.")


if __name__ == "__main__":
    main()
