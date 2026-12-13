"""Unit tests for Pydantic SensorEvent validation and malformed payload handling."""

import json

from iot_pipeline.models import validate_raw_payload


def test_valid_sensor_event():
    payload = json.dumps(
        {
            "event_id": "evt-1",
            "sensor_id": "sensor-001",
            "event_time": "2026-12-01T00:01:05Z",
            "temperature_c": 22.5,
        }
    )
    result = validate_raw_payload(payload)
    assert result.failure_reason is None
    assert result.event is not None
    assert result.event.sensor_id == "sensor-001"
    assert result.event.temperature_c == 22.5


def test_invalid_json_returns_reason():
    result = validate_raw_payload('{"event_id": "evt-1", "temperature_c":')
    assert result.event is None
    assert result.failure_reason is not None
    assert result.failure_reason.startswith("invalid_json:")


def test_invalid_utf8_returns_reason():
    result = validate_raw_payload(b"\xff\xfe\xfd")
    assert result.event is None
    assert result.failure_reason is not None
    assert result.failure_reason.startswith("invalid_utf8:")


def test_non_object_json_returns_reason():
    result = validate_raw_payload("[1, 2, 3]")
    assert result.event is None
    assert result.failure_reason is not None
    assert "expected_json_object" in result.failure_reason


def test_missing_required_field_returns_reason():
    payload = json.dumps(
        {
            "event_id": "evt-2",
            "sensor_id": "sensor-001",
            "event_time": "2026-12-01T00:01:05Z",
        }
    )
    result = validate_raw_payload(payload)
    assert result.event is None
    assert result.failure_reason is not None
    assert "temperature_c" in result.failure_reason


def test_out_of_range_temperature_returns_reason():
    payload = json.dumps(
        {
            "event_id": "evt-3",
            "sensor_id": "sensor-001",
            "event_time": "2026-12-01T00:01:05Z",
            "temperature_c": 250.0,
        }
    )
    result = validate_raw_payload(payload)
    assert result.event is None
    assert result.failure_reason is not None
    assert "temperature_c" in result.failure_reason


def test_naive_timestamp_is_rejected():
    payload = json.dumps(
        {
            "event_id": "evt-4",
            "sensor_id": "sensor-001",
            "event_time": "2026-12-01T00:01:05",
            "temperature_c": 21.0,
        }
    )
    result = validate_raw_payload(payload)
    assert result.event is None
    assert result.failure_reason is not None
    assert "timezone" in result.failure_reason


def test_extra_field_is_rejected():
    payload = json.dumps(
        {
            "event_id": "evt-5",
            "sensor_id": "sensor-001",
            "event_time": "2026-12-01T00:01:05Z",
            "temperature_c": 21.0,
            "unexpected": 123,
        }
    )
    result = validate_raw_payload(payload)
    assert result.event is None
    assert result.failure_reason is not None
    assert "schema_validation" in result.failure_reason
