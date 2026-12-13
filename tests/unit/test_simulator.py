"""Unit tests for deterministic simulator and seeded fault injection."""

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


def test_default_fault_rates_meet_requirements():
    _, stats = generate_events(
        num_events=1000,
        num_sensors=5,
        interval_seconds=5,
        seed=42,
        late_rate=0.06,
        malformed_rate=0.02,
        window_size_seconds=120,
        allowed_lateness_seconds=60,
    )
    total_late = stats.valid_late_within_allowance + stats.valid_late_beyond_allowance
    assert total_late / stats.total_lines >= 0.05
    assert stats.valid_late_beyond_allowance > 0
    assert stats.malformed / stats.total_lines >= 0.01
