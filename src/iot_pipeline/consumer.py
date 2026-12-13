"""Kafka consumer with validation, Python tumbling windows, safe sink, and manual commit."""

from __future__ import annotations

import argparse
import logging
import os
import signal
import time

from confluent_kafka import Consumer, KafkaError, Message

from iot_pipeline.config import PipelineSettings
from iot_pipeline.db import (
    acquire_writer_lock,
    apply_migrations,
    connect,
    is_event_processed,
    load_open_windows,
    load_watermark,
    persist_dead_letter,
    persist_window_decision,
)
from iot_pipeline.models import validate_raw_payload
from iot_pipeline.windowing import TumblingWindowAggregator

logger = logging.getLogger(__name__)


def _extract_dead_letter_dedup_key(msg: Message) -> str:
    """Use the producer's stable record_id header when present, else Kafka coordinates."""
    headers = msg.headers() or []
    for key, value in headers:
        if key == "record_id" and value is not None:
            return value.decode("utf-8", errors="replace")
    return f"__invalid__:{msg.topic()}:{msg.partition()}:{msg.offset()}"


def _handle_message(
    msg: Message,
    conn,
    aggregator: TumblingWindowAggregator,
    consumer_group: str,
) -> tuple[str, bool]:
    """Validate, deduplicate BEFORE mutating Python state, aggregate, and persist.

    Returns (outcome, newly_inserted).
    """
    raw_bytes = msg.value() or b""
    raw_text = raw_bytes.decode("utf-8", errors="replace")
    validation = validate_raw_payload(raw_bytes)

    if validation.event is None:
        dedup_key = _extract_dead_letter_dedup_key(msg)
        inserted = persist_dead_letter(
            conn,
            consumer_group=consumer_group,
            dedup_key=dedup_key,
            kafka_topic=msg.topic(),
            kafka_partition=msg.partition(),
            kafka_offset=msg.offset(),
            raw_payload=raw_text,
            failure_reason=validation.failure_reason or "unknown_validation_error",
            watermark=aggregator.watermark,
        )
        return "dead_letter", inserted

    # Check processed_events BEFORE mutating Python's aggregator or watermark state.
    if is_event_processed(conn, validation.event.event_id):
        conn.commit()
        return "duplicate", False

    decision = aggregator.process(validation.event)
    inserted = persist_window_decision(
        conn,
        consumer_group=consumer_group,
        kafka_topic=msg.topic(),
        kafka_partition=msg.partition(),
        kafka_offset=msg.offset(),
        decision=decision,
        new_watermark=aggregator.watermark,
    )
    return decision.status, inserted


def run_consumer(
    settings: PipelineSettings,
    *,
    max_messages: int = 0,
    idle_exit_seconds: float = 0.0,
) -> dict[str, int | float]:
    """Run the streaming consumer loop until stopped or optional limits are reached."""
    running = True

    def _stop(_signum, _frame) -> None:
        nonlocal running
        logger.info("Shutdown signal received; stopping after current message.")
        running = False

    signal.signal(signal.SIGINT, _stop)
    signal.signal(signal.SIGTERM, _stop)

    conn = connect(settings.postgres_dsn)
    try:
        acquire_writer_lock(conn)
        applied = apply_migrations(conn, settings.migrations_dir)
        if applied:
            logger.info("Applied migrations: %s", ", ".join(applied))

        initial_watermark = load_watermark(conn, settings.kafka_consumer_group)
        open_windows = load_open_windows(
            conn,
            watermark=initial_watermark,
            allowed_lateness_seconds=settings.window.allowed_lateness_seconds,
        )
        conn.commit()
        if initial_watermark is not None:
            logger.info(
                "Recovered watermark=%s and %d open window(s) from PostgreSQL",
                initial_watermark.isoformat(),
                len(open_windows),
            )

        aggregator = TumblingWindowAggregator(
            window_size_seconds=settings.window.window_size_seconds,
            allowed_lateness_seconds=settings.window.allowed_lateness_seconds,
            initial_watermark=initial_watermark,
            initial_windows=open_windows,
        )

        consumer = Consumer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "group.id": settings.kafka_consumer_group,
                "auto.offset.reset": "earliest",
                "enable.auto.commit": False,
                "session.timeout.ms": 6000,
                "heartbeat.interval.ms": 2000,
            }
        )
        consumer.subscribe([settings.kafka_topic])
        logger.info(
            "Subscribed to topic=%s group=%s window=%ds allowed_lateness=%ds (student=%s, mod3=%d)",
            settings.kafka_topic,
            settings.kafka_consumer_group,
            settings.window.window_size_seconds,
            settings.window.allowed_lateness_seconds,
            settings.window.student_id,
            settings.window.mod_3,
        )

        counts = {
            "accepted": 0,
            "late": 0,
            "dead_letter": 0,
            "duplicates_skipped": 0,
            "processed": 0,
        }
        start_time = time.perf_counter()
        last_msg_time = start_time
        crash_at = settings.simulate_crash_after_commit_at

        try:
            while running:
                msg = consumer.poll(timeout=1.0)
                if msg is None:
                    if (
                        idle_exit_seconds > 0
                        and (time.perf_counter() - last_msg_time) >= idle_exit_seconds
                    ):
                        break
                    continue

                if msg.error():
                    if msg.error().code() in (
                        KafkaError._PARTITION_EOF,
                        KafkaError.UNKNOWN_TOPIC_OR_PART,
                    ):
                        continue
                    raise RuntimeError(f"Kafka consumer error: {msg.error()}")

                last_msg_time = time.perf_counter()

                # 1. Validate, deduplicate, aggregate in Python, and commit PostgreSQL FIRST.
                outcome, inserted = _handle_message(
                    msg, conn, aggregator, settings.kafka_consumer_group
                )
                counts["processed"] += 1
                if inserted:
                    counts[outcome] += 1
                else:
                    counts["duplicates_skipped"] += 1

                # Optional crash-injection hook AFTER DB commit and BEFORE Kafka offset commit.
                if inserted and crash_at > 0 and counts["processed"] == crash_at:
                    logger.warning(
                        "SIMULATE_CRASH_AFTER_COMMIT_AT=%d reached at offset=%d: "
                        "DB transaction committed, crashing BEFORE Kafka offset commit!",
                        crash_at,
                        msg.offset(),
                    )
                    os._exit(137)

                # 2. Commit the Kafka offset ONLY AFTER PostgreSQL commit succeeds.
                consumer.commit(message=msg, asynchronous=False)

                if max_messages > 0 and counts["processed"] >= max_messages:
                    break
        finally:
            consumer.close()
    finally:
        conn.close()

    elapsed = time.perf_counter() - start_time
    counts["elapsed_seconds"] = elapsed
    counts["throughput_eps"] = counts["processed"] / elapsed if elapsed > 0 else 0.0
    logger.info("Consumer finished: %s", counts)
    return counts


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = PipelineSettings.from_env()
    parser = argparse.ArgumentParser(description="Run the IoT streaming Kafka consumer.")
    parser.add_argument("--max-messages", type=int, default=0)
    parser.add_argument("--idle-exit-seconds", type=float, default=0.0)
    args = parser.parse_args()
    run_consumer(
        settings,
        max_messages=args.max_messages,
        idle_exit_seconds=args.idle_exit_seconds,
    )


if __name__ == "__main__":
    main()
