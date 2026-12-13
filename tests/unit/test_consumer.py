"""Consumer deduplication must happen before stateful aggregation."""

from unittest.mock import Mock

from iot_pipeline.consumer import _handle_message
from iot_pipeline.windowing import TumblingWindowAggregator


def test_duplicate_with_changed_timestamp_cannot_advance_watermark(monkeypatch):
    msg = Mock()
    msg.value.return_value = (
        b'{"event_id":"existing","sensor_id":"s","event_time":"2026-12-01T01:00:00Z",'
        b'"temperature_c":10}'
    )
    conn = Mock()
    aggregator = TumblingWindowAggregator(120, 60)
    monkeypatch.setattr("iot_pipeline.consumer.is_event_processed", lambda conn, event_id: True)

    assert _handle_message(msg, conn, aggregator, "group") == ("duplicate", False)
    assert aggregator.watermark is None
    assert aggregator.windows == {}
    conn.commit.assert_called_once()
