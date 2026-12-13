"""Kafka producer that creates the single-partition topic and replays JSONL events."""

from __future__ import annotations

import argparse
import hashlib
import json
import logging
import time
from datetime import datetime
from pathlib import Path

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

from iot_pipeline.config import PipelineSettings
from iot_pipeline.simulator import generate_events, write_events_jsonl

logger = logging.getLogger(__name__)


def ensure_topic(bootstrap_servers: str, topic: str, num_partitions: int = 1) -> None:
    """Create the Kafka topic with the configured partition count if it does not exist."""
    if num_partitions != 1:
        raise ValueError("Replay requires exactly one Kafka partition")
    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    metadata = admin.list_topics(timeout=10)
    if topic in metadata.topics:
        if len(metadata.topics[topic].partitions) != 1:
            raise ValueError(f"Topic {topic} must have exactly one partition")
        return

    new_topic = NewTopic(topic=topic, num_partitions=num_partitions, replication_factor=1)
    futures = admin.create_topics([new_topic])
    for topic_name, future in futures.items():
        try:
            future.result()
            logger.info("Created topic %s with %d partition(s)", topic_name, num_partitions)
        except Exception as exc:
            if "TOPIC_ALREADY_EXISTS" not in str(exc):
                raise


def _extract_message_key(line: bytes) -> bytes | None:
    """Use sensor_id as the Kafka message key so per-sensor events stay ordered."""
    try:
        parsed = json.loads(line)
    except (ValueError, RecursionError):
        return b"__malformed__"
    if isinstance(parsed, dict) and isinstance(parsed.get("sensor_id"), str):
        return parsed["sensor_id"].encode("utf-8", errors="backslashreplace")
    return b"__malformed__"


def _extract_event_epoch(line: bytes) -> float | None:
    try:
        parsed = json.loads(line)
        ts = parsed.get("event_time")
        if isinstance(ts, str):
            event_time = datetime.fromisoformat(ts)
            if event_time.tzinfo is not None:
                return event_time.timestamp()
    except (ValueError, OverflowError, OSError, RecursionError, AttributeError):
        return None
    return None


def compute_replay_record_id(file_digest: str, line_index: int) -> str:
    """Build a stable replay-record identity from stream digest and line position.

    - Replaying the same JSONL file produces identical IDs even at new Kafka offsets.
    - Two distinct lines in the same file with identical malformed content get
      different line_index values and are NOT collapsed.
    """
    return f"__replay__:{file_digest}:{line_index}"


def replay_file_to_kafka(
    *,
    bootstrap_servers: str,
    topic: str,
    replay_file: Path,
    num_partitions: int = 1,
    replay_speed: float = 0.0,
) -> tuple[int, float]:
    """Replay every line from replay_file into Kafka in exact file order.

    Attaches a stable `record_id` header derived from the file byte hash
    and 0-based line index so malformed records deduplicate cleanly across repeated
    replays without collapsing distinct identical lines.
    """
    ensure_topic(bootstrap_servers, topic, num_partitions=num_partitions)

    producer = Producer(
        {
            "bootstrap.servers": bootstrap_servers,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        }
    )

    contents = replay_file.read_bytes()
    lines = contents.splitlines()
    file_digest = hashlib.sha256(contents).hexdigest()
    delivered = 0
    errors: list[str] = []

    def _on_delivery(err, _msg) -> None:
        nonlocal delivered
        if err is not None:
            errors.append(str(err))
        else:
            delivered += 1

    prev_epoch: float | None = None
    start = time.perf_counter()

    for line_index, line in enumerate(lines):
        if replay_speed > 0.0:
            epoch = _extract_event_epoch(line)
            if epoch is not None and prev_epoch is not None:
                delta = epoch - prev_epoch
                if delta > 0:
                    time.sleep(min(delta / replay_speed, 0.5))
            if epoch is not None and (prev_epoch is None or epoch > prev_epoch):
                prev_epoch = epoch

        key = _extract_message_key(line)
        record_id = compute_replay_record_id(file_digest, line_index)
        producer.produce(
            topic=topic,
            key=key,
            value=line,
            headers=[("record_id", record_id.encode("utf-8"))],
            on_delivery=_on_delivery,
        )
        producer.poll(0)

    remaining = producer.flush(timeout=30)
    elapsed = time.perf_counter() - start

    if remaining > 0:
        raise RuntimeError(f"Timed out with {remaining} undelivered Kafka messages")
    if errors:
        raise RuntimeError(f"Kafka delivery errors: {errors[:5]}")

    return delivered, elapsed


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = PipelineSettings.from_env()

    parser = argparse.ArgumentParser(description="Generate (if missing) and replay JSONL to Kafka.")
    parser.add_argument("--replay-file", type=Path, default=settings.replay_file)
    parser.add_argument("--replay-speed", type=float, default=60.0)
    parser.add_argument("--generate-if-missing", action="store_true", default=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--num-events", type=int, default=600)
    parser.add_argument("--num-sensors", type=int, default=5)
    parser.add_argument("--interval-seconds", type=int, default=5)
    parser.add_argument("--late-rate", type=float, default=0.06)
    parser.add_argument("--malformed-rate", type=float, default=0.02)
    args = parser.parse_args()

    if not args.replay_file.exists() and args.generate_if_missing:
        logger.info("Replay file %s not found; generating deterministic dataset.", args.replay_file)
        lines, stats = generate_events(
            num_events=args.num_events,
            num_sensors=args.num_sensors,
            interval_seconds=args.interval_seconds,
            seed=args.seed,
            late_rate=args.late_rate,
            malformed_rate=args.malformed_rate,
            window_size_seconds=settings.window.window_size_seconds,
            allowed_lateness_seconds=settings.window.allowed_lateness_seconds,
        )
        write_events_jsonl(args.replay_file, lines)
        logger.info(
            "Generated %d events (on_time=%d, late_within=%d, late_beyond=%d, malformed=%d)",
            stats.total_lines,
            stats.valid_on_time,
            stats.valid_late_within_allowance,
            stats.valid_late_beyond_allowance,
            stats.malformed,
        )

    count, elapsed = replay_file_to_kafka(
        bootstrap_servers=settings.kafka_bootstrap_servers,
        topic=settings.kafka_topic,
        replay_file=args.replay_file,
        num_partitions=settings.kafka_partitions,
        replay_speed=args.replay_speed,
    )
    rate = count / elapsed if elapsed > 0 else 0.0
    logger.info(
        "Published %d events to topic '%s' in %.3fs (%.1f events/s)",
        count,
        settings.kafka_topic,
        elapsed,
        rate,
    )


if __name__ == "__main__":
    main()
