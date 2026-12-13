"""Unit tests for deterministic simulator and guaranteed seeded fault quotas."""

import pytest

from iot_pipeline.simulator import generate_events


def test_same_seed_produces_identical_stream():
    lines_a, stats_a = generate_events(num_events=400, seed=42)
    lines_b, stats_b = generate_events(num_events=400, seed=42)
    assert lines_a == lines_b
    assert stats_a == stats_b


def test_different_seed_produces_different_stream():
    lines_a, _ = generate_events(num_events=100, seed=1)
    lines_b, _ = generate_events(num_events=100, seed=2)
    assert lines_a != lines_b


@pytest.mark.parametrize("seed", [1, 7, 42, 99, 1234])
@pytest.mark.parametrize("num_events", [100, 600])
def test_default_fault_quotas_guaranteed_for_every_seed(seed: int, num_events: int):
    _, stats = generate_events(
        num_events=num_events,
        num_sensors=5,
        interval_seconds=5,
        seed=seed,
        late_rate=0.06,
        malformed_rate=0.02,
        window_size_seconds=120,
        allowed_lateness_seconds=60,
    )
    total_late = stats.valid_late_within_allowance + stats.valid_late_beyond_allowance
    assert total_late / stats.total_lines >= 0.05
    assert stats.valid_late_beyond_allowance >= 1
    assert stats.malformed / stats.total_lines >= 0.01
    assert (
        stats.valid_on_time
        + stats.valid_late_within_allowance
        + stats.valid_late_beyond_allowance
        + stats.malformed
        == stats.total_lines
    )


@pytest.mark.parametrize("seed", range(10))
def test_fault_quotas_match_actual_arrival_order(seed):
    from datetime import datetime
    from json import loads

    from iot_pipeline.models import validate_raw_payload
    from iot_pipeline.windowing import TumblingWindowAggregator

    lines, stats = generate_events(seed=seed)
    aggregator = TumblingWindowAggregator(120, 60)
    late = too_late = malformed = 0
    for line in lines:
        event = validate_raw_payload(line).event
        if event is None:
            malformed += 1
            continue
        timestamp = datetime.fromisoformat(loads(line)["event_time"])
        if aggregator.watermark is not None and timestamp < aggregator.watermark:
            late += 1
        too_late += aggregator.process(event).status == "late"

    assert late == stats.valid_late_within_allowance + stats.valid_late_beyond_allowance == 36
    assert too_late == stats.valid_late_beyond_allowance == 18
    assert malformed == stats.malformed == 12
