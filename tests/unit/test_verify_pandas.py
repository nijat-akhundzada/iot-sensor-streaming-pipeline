"""Unit tests confirming independent Pandas verification matches Python aggregator."""

import ast
from pathlib import Path

import pandas as pd

import iot_pipeline.verify as verify_module
from iot_pipeline.models import validate_raw_payload
from iot_pipeline.simulator import generate_events, write_events_jsonl
from iot_pipeline.verify import (
    _independent_validate,
    compare_results,
    compute_expected_from_replay,
)
from iot_pipeline.windowing import TumblingWindowAggregator


def test_verify_module_does_not_import_models_or_windowing():
    source = Path(verify_module.__file__).read_text(encoding="utf-8")
    tree = ast.parse(source)
    imports = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module:
            imports.add(node.module)
        elif isinstance(node, ast.Import):
            for alias in node.names:
                imports.add(alias.name)
    assert "iot_pipeline.models" not in imports
    assert "iot_pipeline.windowing" not in imports


def test_independent_validate_rejects_bool_and_extra_fields():
    assert (
        _independent_validate(
            '{"event_id":"e1","sensor_id":"s1","event_time":"2026-12-01T00:00:00Z","temperature_c":true}'
        )
        is None
    )
    assert (
        _independent_validate(
            '{"event_id":"e1","sensor_id":"s1","event_time":"2026-12-01T00:00:00Z","temperature_c":20.0,"extra":1}'
        )
        is None
    )
    assert (
        _independent_validate(
            '{"event_id":"e1","sensor_id":"s1","event_time":"2026-12-01T00:00:00","temperature_c":20.0}'
        )
        is None
    )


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
    persisted: dict[tuple[str, object], dict] = {}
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
        else:
            persisted[(decision.event.sensor_id, decision.window_start)] = {
                "sensor_id": decision.event.sensor_id,
                "window_start": decision.window_start,
                "window_end": decision.window_end,
                "event_count": decision.event_count,
                "temp_sum": decision.temp_sum,
                "avg_temperature": decision.avg_temperature,
            }

    # Confirm closed windows were evicted from in-memory state.
    assert len(agg.windows) < len(persisted)

    actual_df = pd.DataFrame(list(persisted.values()))
    mismatches = compare_results(expected, actual_df, actual_late, actual_dead)
    assert mismatches == []


def test_verifier_compares_sum_and_rejects_nonfinite_results(tmp_path: Path):
    replay_file = tmp_path / "input.jsonl"
    replay_file.write_text(
        '{"event_id":"one","sensor_id":"s","event_time":"2026-12-01T00:00:00Z","temperature_c":8}'
    )
    expected = compute_expected_from_replay(
        replay_file, window_size_seconds=120, allowed_lateness_seconds=60
    )
    actual = expected.window_aggregates.copy()
    actual.loc[0, "temp_sum"] = 9.0
    assert compare_results(expected, actual, 0, 0)
    actual.loc[0, "temp_sum"] = float("nan")
    assert compare_results(expected, actual, 0, 0)
