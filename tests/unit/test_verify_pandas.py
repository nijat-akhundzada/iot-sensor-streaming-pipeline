"""Unit test confirming aggregator matches independent Pandas verification."""

from pathlib import Path

import pandas as pd

from iot_pipeline.models import validate_raw_payload
from iot_pipeline.simulator import generate_events, write_events_jsonl
from iot_pipeline.verify import compare_results, compute_expected_from_replay
from iot_pipeline.windowing import TumblingWindowAggregator


def test_pandas_verification_matches_pure_python_aggregator(tmp_path: Path):
    replay_file = tmp_path / "events.jsonl"
    lines, _ = generate_events(
        num_events=500,
        num_sensors=5,
        interval_seconds=5,
        seed=42,
        late_rate=0.08,
        malformed_rate=0.03,
        window_size_seconds=120,
        allowed_lateness_seconds=60,
    )
    # Inject a duplicate valid event at the end to verify duplicate handling too.
    duplicate_line = next(line for line in lines if validate_raw_payload(line).event is not None)
    lines.append(duplicate_line)
    write_events_jsonl(replay_file, lines)

    expected = compute_expected_from_replay(
        replay_file,
        window_size_seconds=120,
        allowed_lateness_seconds=60,
    )
    assert expected.duplicates_skipped == 1
    assert expected.late_events_count > 0
    assert expected.dead_letter_count > 0

    agg = TumblingWindowAggregator(window_size_seconds=120, allowed_lateness_seconds=60)
    seen: set[str] = set()
    actual_late = 0
    actual_dead = 0

    for line in lines:
        res = validate_raw_payload(line)
        if res.event is None:
            actual_dead += 1
            continue
        if res.event.event_id in seen:
            continue
        seen.add(res.event.event_id)
        decision = agg.process(res.event)
        if decision.status == "late":
            actual_late += 1

    actual_rows = [
        {
            "sensor_id": w.sensor_id,
            "window_start": w.window_start,
            "window_end": w.window_end,
            "event_count": w.event_count,
            "temp_sum": w.temp_sum,
            "avg_temperature": w.avg_temperature,
        }
        for w in agg.windows.values()
    ]
    actual_df = pd.DataFrame(actual_rows)
    mismatches = compare_results(expected, actual_df, actual_late, actual_dead)
    assert mismatches == []
