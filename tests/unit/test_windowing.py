"""Unit tests for pure-Python tumbling-window aggregation, watermark, and eviction."""

from datetime import UTC, datetime

import pytest

from iot_pipeline.models import SensorEvent
from iot_pipeline.windowing import (
    TumblingWindowAggregator,
    WindowAccumulator,
    compute_window_bounds,
)


def _ev(event_id: str, sensor_id: str, iso_time: str, temp: float) -> SensorEvent:
    return SensorEvent(
        event_id=event_id,
        sensor_id=sensor_id,
        event_time=datetime.fromisoformat(iso_time.replace("Z", "+00:00")),
        temperature_c=temp,
    )


def test_compute_window_bounds_120s():
    start, end = compute_window_bounds(datetime(2026, 12, 1, 0, 2, 45, tzinfo=UTC), 120)
    assert start == datetime(2026, 12, 1, 0, 2, 0, tzinfo=UTC)
    assert end == datetime(2026, 12, 1, 0, 4, 0, tzinfo=UTC)


def test_on_time_aggregation_computed_in_python():
    agg = TumblingWindowAggregator(window_size_seconds=120, allowed_lateness_seconds=60)
    d1 = agg.process(_ev("e1", "sensor-001", "2026-12-01T00:00:10Z", 20.0))
    d2 = agg.process(_ev("e2", "sensor-001", "2026-12-01T00:01:59Z", 30.0))

    assert d1.status == "accepted"
    assert d1.event_count == 1
    assert d1.temp_sum == pytest.approx(20.0)
    assert d1.avg_temperature == pytest.approx(20.0)

    assert d2.status == "accepted"
    assert d2.event_count == 2
    assert d2.temp_sum == pytest.approx(50.0)
    assert d2.avg_temperature == pytest.approx(25.0)


def test_late_event_within_allowed_lateness_updates_window():
    agg = TumblingWindowAggregator(window_size_seconds=120, allowed_lateness_seconds=60)
    agg.process(_ev("e1", "sensor-001", "2026-12-01T00:00:30Z", 20.0))
    # Advance watermark to 00:03:00 (exact boundary of window_end 00:02:00 + 60s)
    agg.process(_ev("e2", "sensor-002", "2026-12-01T00:03:00Z", 18.0))
    # Late event for [00:00, 00:02) arriving right at boundary -> still accepted
    d3 = agg.process(_ev("e3", "sensor-001", "2026-12-01T00:01:10Z", 26.0))

    assert d3.status == "accepted"
    assert d3.event_count == 2
    assert d3.temp_sum == pytest.approx(46.0)
    assert d3.avg_temperature == pytest.approx(23.0)


def test_closed_window_is_evicted_and_late_event_isolated():
    agg = TumblingWindowAggregator(window_size_seconds=120, allowed_lateness_seconds=60)
    agg.process(_ev("e1", "sensor-001", "2026-12-01T00:00:30Z", 20.0))
    closed_key = ("sensor-001", datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC))
    assert closed_key in agg.windows

    # Advance watermark to 00:03:01 (strictly past 00:02:00 + 60s) -> evicts closed window
    agg.process(_ev("e2", "sensor-002", "2026-12-01T00:03:01Z", 18.0))
    assert closed_key not in agg.windows

    d3 = agg.process(_ev("e3", "sensor-001", "2026-12-01T00:01:10Z", 99.0))
    assert d3.status == "late"
    assert d3.event_count is None
    assert closed_key not in agg.windows


def test_watermark_and_open_window_recovery():
    open_win = WindowAccumulator(
        sensor_id="sensor-001",
        window_start=datetime(2026, 12, 1, 0, 4, 0, tzinfo=UTC),
        window_end=datetime(2026, 12, 1, 0, 6, 0, tzinfo=UTC),
        event_count=2,
        temp_sum=40.0,
    )
    closed_win = WindowAccumulator(
        sensor_id="sensor-001",
        window_start=datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC),
        window_end=datetime(2026, 12, 1, 0, 2, 0, tzinfo=UTC),
        event_count=3,
        temp_sum=60.0,
    )
    agg = TumblingWindowAggregator(
        window_size_seconds=120,
        allowed_lateness_seconds=60,
        initial_watermark=datetime(2026, 12, 1, 0, 5, 0, tzinfo=UTC),
        initial_windows=[open_win, closed_win],
    )
    assert ("sensor-001", datetime(2026, 12, 1, 0, 0, 0, tzinfo=UTC)) not in agg.windows
    assert ("sensor-001", datetime(2026, 12, 1, 0, 4, 0, tzinfo=UTC)) in agg.windows

    d_open = agg.process(_ev("e_new", "sensor-001", "2026-12-01T00:05:10Z", 26.0))
    assert d_open.status == "accepted"
    assert d_open.event_count == 3
    assert d_open.temp_sum == pytest.approx(66.0)
    assert d_open.avg_temperature == pytest.approx(22.0)

    d_old = agg.process(_ev("e_old", "sensor-001", "2026-12-01T00:01:00Z", 21.0))
    assert d_old.status == "late"
    assert agg.watermark == datetime(2026, 12, 1, 0, 5, 10, tzinfo=UTC)
