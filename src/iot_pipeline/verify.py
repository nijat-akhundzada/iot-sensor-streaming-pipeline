"""Independent Pandas verification script.

Intentionally does NOT import application validation (models.py) or windowing
(windowing.py) logic. Re-parses, validates, deduplicates, applies the watermark
rule, and aggregates directly from the JSONL replay file in exact replay order
using Pandas, then compares against PostgreSQL.
"""

from __future__ import annotations

import argparse
import json
import math
import re
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pandas as pd
import psycopg

from iot_pipeline.config import PipelineSettings

_EXPECTED_KEYS = {"event_id", "sensor_id", "event_time", "temperature_c"}
_SENSOR_ID_PATTERN = re.compile(r"^[A-Za-z0-9._-]+$")
_MIN_TEMP_C = -50.0
_MAX_TEMP_C = 100.0


@dataclass(frozen=True)
class ExpectedResults:
    """Independently computed expectations from the replay file."""

    window_aggregates: pd.DataFrame
    late_events_count: int
    dead_letter_count: int
    duplicates_skipped: int


def _independent_validate(raw_line: str | bytes) -> tuple[str, str, datetime, float] | None:
    """Independently validate one raw JSONL line without using Pydantic/models.py."""
    try:
        parsed = json.loads(raw_line.decode("utf-8") if isinstance(raw_line, bytes) else raw_line)
    except (ValueError, RecursionError):
        return None

    if not isinstance(parsed, dict) or set(parsed.keys()) != _EXPECTED_KEYS:
        return None

    event_id = parsed["event_id"]
    sensor_id = parsed["sensor_id"]
    event_time_raw = parsed["event_time"]
    temperature_raw = parsed["temperature_c"]

    if not isinstance(event_id, str):
        return None
    event_id = event_id.strip()
    if not (1 <= len(event_id) <= 128) or "\x00" in event_id:
        return None
    try:
        event_id.encode("utf-8")
    except UnicodeError:
        return None

    if not isinstance(sensor_id, str):
        return None
    sensor_id = sensor_id.strip()
    if not (1 <= len(sensor_id) <= 64) or not _SENSOR_ID_PATTERN.fullmatch(sensor_id):
        return None

    if not isinstance(event_time_raw, str):
        return None
    try:
        parsed_time = datetime.fromisoformat(event_time_raw.strip())
    except ValueError:
        return None
    if parsed_time.tzinfo is None or parsed_time.utcoffset() is None:
        return None
    try:
        event_time = parsed_time.astimezone(UTC)
    except OverflowError:
        return None

    if isinstance(temperature_raw, bool) or not isinstance(temperature_raw, (int, float)):
        return None
    if not (_MIN_TEMP_C <= temperature_raw <= _MAX_TEMP_C):
        return None

    return event_id, sensor_id, event_time, float(temperature_raw)


def compute_expected_from_replay(
    replay_file: Path,
    *,
    window_size_seconds: int,
    allowed_lateness_seconds: int,
) -> ExpectedResults:
    """Recompute expected counts and averages using Pandas directly on replay order."""
    lines = replay_file.read_bytes().splitlines()

    watermark: datetime | None = None
    allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
    seen_event_ids: set[str] = set()

    accepted_rows: list[dict] = []
    late_count = 0
    dead_letter_count = 0
    duplicates_skipped = 0

    for raw_line in lines:
        validated = _independent_validate(raw_line)
        if validated is None:
            dead_letter_count += 1
            continue

        event_id, sensor_id, event_time, temperature_c = validated
        if event_id in seen_event_ids:
            duplicates_skipped += 1
            continue
        seen_event_ids.add(event_id)

        epoch_s = math.floor(event_time.timestamp())
        start_epoch = (epoch_s // window_size_seconds) * window_size_seconds
        window_start = datetime.fromtimestamp(start_epoch, tz=UTC)
        window_end = window_start + timedelta(seconds=window_size_seconds)

        if watermark is not None and watermark > (window_end + allowed_lateness):
            late_count += 1
            continue

        if watermark is None or event_time > watermark:
            watermark = event_time

        accepted_rows.append(
            {
                "sensor_id": sensor_id,
                "window_start": window_start,
                "window_end": window_end,
                "temperature_c": temperature_c,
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
    conn = psycopg.connect(dsn)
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
            or not math.isclose(e["temp_sum"], a["temp_sum"], rel_tol=0, abs_tol=atol)
            or not math.isclose(e["avg_temperature"], a["avg_temperature"], rel_tol=0, abs_tol=atol)
        ):
            mismatches.append(
                f"row {idx} mismatch: expected=({e['sensor_id']}, {e['window_start']}, "
                f"count={e['event_count']}, sum={e['temp_sum']:.6f}, avg={e['avg_temperature']:.6f}) vs "
                f"actual=({a['sensor_id']}, {a['window_start']}, "
                f"count={a['event_count']}, sum={a['temp_sum']:.6f}, avg={a['avg_temperature']:.6f})"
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

    print(
        "VERIFICATION PASSED: PostgreSQL matches independent Pandas recomputation within the configured tolerance."
    )


if __name__ == "__main__":
    main()
