"""Event schema and validation rules (Pydantic v2)."""

from __future__ import annotations

import json
import math
from dataclasses import dataclass
from datetime import UTC, datetime

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

MIN_TEMPERATURE_C = -50.0
MAX_TEMPERATURE_C = 100.0


class SensorEvent(BaseModel):
    """Validated IoT temperature reading."""

    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)

    event_id: str = Field(min_length=1, max_length=128)
    sensor_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9._-]+$")
    event_time: datetime
    temperature_c: float

    @field_validator("event_time")
    @classmethod
    def ensure_utc_timezone(cls, value: datetime) -> datetime:
        if value.tzinfo is None or value.utcoffset() is None:
            raise ValueError("event_time must include a timezone offset (e.g. Z or +00:00)")
        return value.astimezone(UTC)

    @field_validator("temperature_c")
    @classmethod
    def validate_temperature(cls, value: float) -> float:
        if not math.isfinite(value):
            raise ValueError("temperature_c must be finite")
        if value < MIN_TEMPERATURE_C or value > MAX_TEMPERATURE_C:
            raise ValueError(
                f"temperature_c must be between {MIN_TEMPERATURE_C} and {MAX_TEMPERATURE_C}"
            )
        return float(value)


@dataclass(frozen=True)
class EventValidationResult:
    """Result of validating one raw message payload."""

    event: SensorEvent | None
    failure_reason: str | None


def validate_raw_payload(raw_payload: str | bytes) -> EventValidationResult:
    """Decode JSON and validate a raw Kafka message into a SensorEvent.

    Never raises on malformed input; returns an explicit failure_reason instead.
    """
    if isinstance(raw_payload, bytes):
        try:
            text = raw_payload.decode("utf-8")
        except UnicodeDecodeError as exc:
            return EventValidationResult(event=None, failure_reason=f"invalid_utf8: {exc}")
    else:
        text = raw_payload

    try:
        parsed = json.loads(text)
    except json.JSONDecodeError as exc:
        return EventValidationResult(event=None, failure_reason=f"invalid_json: {exc.msg}")

    if not isinstance(parsed, dict):
        return EventValidationResult(
            event=None,
            failure_reason=f"expected_json_object: got {type(parsed).__name__}",
        )

    try:
        event = SensorEvent.model_validate(parsed)
    except ValidationError as exc:
        details = "; ".join(
            f"{'.'.join(str(part) for part in err['loc']) or 'payload'}: {err['msg']}"
            for err in exc.errors()
        )
        return EventValidationResult(event=None, failure_reason=f"schema_validation: {details}")

    return EventValidationResult(event=event, failure_reason=None)
