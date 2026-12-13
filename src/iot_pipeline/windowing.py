"""Pure-Python tumbling-window aggregation and event-time watermark logic.

This module intentionally has zero dependencies on Kafka or PostgreSQL so it can
be unit-tested directly without any external services.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Literal

from iot_pipeline.models import SensorEvent


def compute_window_bounds(
    event_time: datetime, window_size_seconds: int
) -> tuple[datetime, datetime]:
    """Return the half-open tumbling window [window_start, window_end) in UTC."""
    if window_size_seconds <= 0:
        raise ValueError("window_size_seconds must be positive")
    utc_time = event_time.astimezone(UTC)
    epoch_seconds = int(utc_time.timestamp())
    start_epoch = (epoch_seconds // window_size_seconds) * window_size_seconds
    window_start = datetime.fromtimestamp(start_epoch, tz=UTC)
    window_end = window_start + timedelta(seconds=window_size_seconds)
    return window_start, window_end


@dataclass
class WindowAccumulator:
    """Running aggregate for a single (sensor_id, window_start) tumbling window."""

    sensor_id: str
    window_start: datetime
    window_end: datetime
    event_count: int = 0
    temp_sum: float = 0.0

    @property
    def avg_temperature(self) -> float:
        if self.event_count == 0:
            raise ValueError("Cannot compute average for an empty window")
        return self.temp_sum / self.event_count

    def add(self, temperature_c: float) -> None:
        self.event_count += 1
        self.temp_sum += temperature_c


@dataclass(frozen=True)
class WindowDecision:
    """Classification of a valid event against the current event-time watermark."""

    status: Literal["accepted", "late"]
    event: SensorEvent
    window_start: datetime
    window_end: datetime
    watermark_at_arrival: datetime
    accumulator: WindowAccumulator | None


class TumblingWindowAggregator:
    """Stateful tumbling-window aggregator with watermark and allowed lateness.

    Rule:
      - Watermark W is the maximum event_time observed among accepted events.
      - A window [window_start, window_end) is closed when:
            W > window_end + allowed_lateness
      - Events for closed windows are classified as "late" and never mixed into
        window aggregates.
      - Events within allowed lateness update their target window aggregate.
    """

    def __init__(
        self,
        window_size_seconds: int,
        allowed_lateness_seconds: int,
        initial_watermark: datetime | None = None,
    ) -> None:
        if window_size_seconds <= 0:
            raise ValueError("window_size_seconds must be positive")
        if allowed_lateness_seconds < 0:
            raise ValueError("allowed_lateness_seconds cannot be negative")
        self.window_size_seconds = window_size_seconds
        self.allowed_lateness_seconds = allowed_lateness_seconds
        self._allowed_lateness = timedelta(seconds=allowed_lateness_seconds)
        self.watermark: datetime | None = (
            initial_watermark.astimezone(UTC) if initial_watermark is not None else None
        )
        self.windows: dict[tuple[str, datetime], WindowAccumulator] = {}

    def is_window_closed(self, window_end: datetime) -> bool:
        """Return True iff the current watermark has passed window_end + allowed_lateness."""
        if self.watermark is None:
            return False
        return self.watermark > (window_end + self._allowed_lateness)

    def process(self, event: SensorEvent) -> WindowDecision:
        """Evaluate one validated event and update watermark/window state if accepted."""
        window_start, window_end = compute_window_bounds(event.event_time, self.window_size_seconds)
        watermark_before = self.watermark if self.watermark is not None else event.event_time

        if self.is_window_closed(window_end):
            return WindowDecision(
                status="late",
                event=event,
                window_start=window_start,
                window_end=window_end,
                watermark_at_arrival=watermark_before,
                accumulator=None,
            )

        if self.watermark is None or event.event_time > self.watermark:
            self.watermark = event.event_time

        key = (event.sensor_id, window_start)
        accumulator = self.windows.get(key)
        if accumulator is None:
            accumulator = WindowAccumulator(
                sensor_id=event.sensor_id,
                window_start=window_start,
                window_end=window_end,
            )
            self.windows[key] = accumulator

        accumulator.add(event.temperature_c)

        return WindowDecision(
            status="accepted",
            event=event,
            window_start=window_start,
            window_end=window_end,
            watermark_at_arrival=watermark_before,
            accumulator=accumulator,
        )
