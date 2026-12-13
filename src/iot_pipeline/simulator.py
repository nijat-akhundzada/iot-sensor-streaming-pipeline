"""Deterministic IoT temperature sensor simulator with guaranteed seeded fault injection."""

from __future__ import annotations

import argparse
import json
import math
import random
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

from iot_pipeline.config import PipelineSettings

NAMESPACE_UUID = uuid.UUID("7f3d58a2-6348-4e64-9d88-202620060200")
DEFAULT_START_TIME = datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)


@dataclass(frozen=True)
class SimulationStats:
    """Summary of a generated JSONL event file."""

    total_lines: int
    valid_on_time: int
    valid_late_within_allowance: int
    valid_late_beyond_allowance: int
    malformed: int


def _deterministic_event_id(seed: int, seq: int) -> str:
    return str(uuid.uuid5(NAMESPACE_UUID, f"seed={seed}:seq={seq}"))


def _build_malformed_line(rng: random.Random, event_id: str, sensor_id: str, ts: str) -> str:
    """Return one of several malformed payload shapes for dead-letter testing."""
    kind = rng.choice(
        [
            "invalid_json",
            "missing_temperature",
            "out_of_range_temperature",
            "bad_timestamp",
            "wrong_type",
        ]
    )
    if kind == "invalid_json":
        return f'{{"event_id": "{event_id}", "sensor_id": "{sensor_id}", "temperature_c":'
    if kind == "missing_temperature":
        return json.dumps(
            {
                "event_id": event_id,
                "sensor_id": sensor_id,
                "event_time": ts,
            }
        )
    if kind == "out_of_range_temperature":
        return json.dumps(
            {
                "event_id": event_id,
                "sensor_id": sensor_id,
                "event_time": ts,
                "temperature_c": 250.5,
            }
        )
    if kind == "bad_timestamp":
        return json.dumps(
            {
                "event_id": event_id,
                "sensor_id": sensor_id,
                "event_time": "not-a-timestamp",
                "temperature_c": 22.0,
            }
        )
    return json.dumps(
        {
            "event_id": event_id,
            "sensor_id": sensor_id,
            "event_time": ts,
            "temperature_c": "hot",
        }
    )


def generate_events(
    *,
    num_events: int = 600,
    num_sensors: int = 5,
    interval_seconds: int = 5,
    seed: int = 42,
    late_rate: float = 0.06,
    malformed_rate: float = 0.02,
    window_size_seconds: int = 120,
    allowed_lateness_seconds: int = 60,
    start_time: datetime = DEFAULT_START_TIME,
) -> tuple[list[str], SimulationStats]:
    """Generate deterministic JSONL lines with guaranteed seeded late and malformed quotas.

    Same seed and arguments always produce byte-for-byte identical output lines.
    Uses exact quota sampling (math.ceil) so late and malformed counts never fall
    below configured rates due to random variance, and always includes events beyond
    allowed lateness when the stream duration supports them.
    """
    if num_events <= 0:
        raise ValueError("num_events must be positive")
    if num_sensors <= 0:
        raise ValueError("num_sensors must be positive")
    if interval_seconds <= 0 or window_size_seconds <= 0 or allowed_lateness_seconds < 0:
        raise ValueError("Invalid interval, window size, or allowed lateness")
    if not (0.0 <= late_rate < 1.0):
        raise ValueError("late_rate must be in [0, 1)")
    if not (0.0 <= malformed_rate < 1.0):
        raise ValueError("malformed_rate must be in [0, 1)")
    if late_rate + malformed_rate >= 1.0:
        raise ValueError("late_rate + malformed_rate must be < 1")

    rng = random.Random(seed)
    sensors = [f"sensor-{i:03d}" for i in range(1, num_sensors + 1)]
    base_temps = {s: 20.0 + ((idx % 20) * 1.5) for idx, s in enumerate(sensors)}
    closed_threshold = window_size_seconds + allowed_lateness_seconds

    target_malformed = math.ceil(num_events * malformed_rate) if malformed_rate > 0 else 0
    target_late = math.ceil(num_events * late_rate) if late_rate > 0 else 0

    all_indices = list(range(num_events))
    malformed_indices = set(rng.sample(range(1, num_events), target_malformed))

    eligible_beyond = [
        i
        for i in all_indices
        if i not in malformed_indices and (i * interval_seconds) > (closed_threshold + 30)
    ]
    eligible_within = [
        i for i in all_indices if i not in malformed_indices and (i * interval_seconds) > 15
    ]

    if target_late > len(eligible_within):
        raise ValueError(
            f"Stream is too short to inject {target_late} late events "
            f"(only {len(eligible_within)} eligible positions)"
        )

    target_beyond = 0
    if target_late > 0 and eligible_beyond:
        target_beyond = min(len(eligible_beyond), max(1, target_late // 2))
    late_beyond_indices = set(rng.sample(eligible_beyond, target_beyond))

    remaining_late = target_late - target_beyond
    within_candidates = [i for i in eligible_within if i not in late_beyond_indices]
    late_within_indices = set(rng.sample(within_candidates, remaining_late))
    watermark = start_time

    lines: list[str] = []
    valid_on_time = 0
    valid_late_within = 0
    valid_late_beyond = 0
    malformed = 0

    for seq in all_indices:
        sensor_id = sensors[seq % num_sensors]
        event_id = _deterministic_event_id(seed, seq)
        stream_time = start_time + timedelta(seconds=seq * interval_seconds)
        elapsed_seconds = seq * interval_seconds

        wave = 3.0 * math.sin(elapsed_seconds / 300.0)
        temperature = round(base_temps[sensor_id] + wave + rng.uniform(-0.8, 0.8), 2)

        if seq in malformed_indices:
            lines.append(_build_malformed_line(rng, event_id, sensor_id, stream_time.isoformat()))
            malformed += 1
            continue

        if seq in late_beyond_indices:
            event_time = watermark - timedelta(seconds=closed_threshold + rng.randint(1, 180))
            valid_late_beyond += 1
        elif seq in late_within_indices:
            # Even at an exact window boundary, the preceding microsecond remains
            # admissible because window closure uses a strict greater-than check.
            event_time = watermark - timedelta(microseconds=1)
            valid_late_within += 1
        else:
            event_time = stream_time
            watermark = stream_time
            valid_on_time += 1

        payload = {
            "event_id": event_id,
            "sensor_id": sensor_id,
            "event_time": event_time.isoformat().replace("+00:00", "Z"),
            "temperature_c": temperature,
        }
        lines.append(json.dumps(payload))

    stats = SimulationStats(
        total_lines=len(lines),
        valid_on_time=valid_on_time,
        valid_late_within_allowance=valid_late_within,
        valid_late_beyond_allowance=valid_late_beyond,
        malformed=malformed,
    )
    return lines, stats


def write_events_jsonl(output_path: Path, lines: list[str]) -> None:
    """Write generated event lines to a JSONL file."""
    output_path.parent.mkdir(parents=True, exist_ok=True)
    output_path.write_text("\n".join(lines) + "\n", encoding="utf-8")


def main() -> None:
    settings = PipelineSettings.from_env()
    parser = argparse.ArgumentParser(description="Generate deterministic IoT sensor JSONL data.")
    parser.add_argument("--output", type=Path, default=settings.replay_file)
    parser.add_argument("--num-events", type=int, default=600)
    parser.add_argument("--num-sensors", type=int, default=5)
    parser.add_argument("--interval-seconds", type=int, default=5)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--late-rate", type=float, default=0.06)
    parser.add_argument("--malformed-rate", type=float, default=0.02)
    args = parser.parse_args()

    lines, stats = generate_events(
        num_events=args.num_events,
        num_sensors=args.num_sensors,
        interval_seconds=args.interval_seconds,
        seed=args.seed,
        late_rate=args.late_rate,
        malformed_rate=args.malformed_rate,
        window_size_seconds=settings.window.window_size_seconds,
        allowed_lateness_seconds=settings.window.allowed_lateness_seconds,
    )
    write_events_jsonl(args.output, lines)
    print(
        f"Wrote {stats.total_lines} events to {args.output} "
        f"(on_time={stats.valid_on_time}, "
        f"late_within={stats.valid_late_within_allowance}, "
        f"late_beyond={stats.valid_late_beyond_allowance}, "
        f"malformed={stats.malformed})"
    )


if __name__ == "__main__":
    main()
