"""Real end-to-end throughput benchmark for the streaming pipeline."""

from __future__ import annotations

import argparse
import logging
import tempfile
import time
from pathlib import Path

from iot_pipeline.config import PipelineSettings
from iot_pipeline.consumer import run_consumer
from iot_pipeline.db import acquire_writer_lock, apply_migrations, connect
from iot_pipeline.producer import replay_file_to_kafka
from iot_pipeline.simulator import generate_events, write_events_jsonl

logger = logging.getLogger(__name__)


def run_benchmark(settings: PipelineSettings, num_events: int, seed: int) -> None:
    """Publish num_events to a fresh topic, consume them, and report real throughput."""
    bench_topic = f"{settings.kafka_topic}.bench.{int(time.time())}"
    bench_group = f"{settings.kafka_consumer_group}-bench-{int(time.time())}"

    bench_settings = PipelineSettings(
        student_name=settings.student_name,
        student_id=settings.student_id,
        window=settings.window,
        kafka_bootstrap_servers=settings.kafka_bootstrap_servers,
        kafka_topic=bench_topic,
        kafka_partitions=settings.kafka_partitions,
        kafka_consumer_group=bench_group,
        postgres_host=settings.postgres_host,
        postgres_port=settings.postgres_port,
        postgres_db=settings.postgres_db,
        postgres_user=settings.postgres_user,
        postgres_password=settings.postgres_password,
        replay_file=settings.replay_file,
        migrations_dir=settings.migrations_dir,
        simulate_crash_after_commit_at=0,
    )

    conn = connect(bench_settings.postgres_dsn)
    try:
        acquire_writer_lock(conn)
        apply_migrations(conn, bench_settings.migrations_dir)
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE window_aggregates, processed_events, late_events, "
                "dead_letter_events, pipeline_state"
            )
        conn.commit()
    finally:
        conn.close()

    with tempfile.TemporaryDirectory() as tmpdir:
        replay_path = Path(tmpdir) / "bench_events.jsonl"
        lines, stats = generate_events(
            num_events=num_events,
            num_sensors=5,
            interval_seconds=5,
            seed=seed,
            late_rate=0.06,
            malformed_rate=0.02,
            window_size_seconds=bench_settings.window.window_size_seconds,
            allowed_lateness_seconds=bench_settings.window.allowed_lateness_seconds,
        )
        write_events_jsonl(replay_path, lines)

        pub_count, pub_elapsed = replay_file_to_kafka(
            bootstrap_servers=bench_settings.kafka_bootstrap_servers,
            topic=bench_topic,
            replay_file=replay_path,
            num_partitions=bench_settings.kafka_partitions,
            replay_speed=0.0,
        )
        pub_eps = pub_count / pub_elapsed if pub_elapsed > 0 else 0.0

    result = run_consumer(bench_settings, max_messages=pub_count, idle_exit_seconds=10.0)
    if result["processed"] != pub_count:
        raise RuntimeError(f"Benchmark consumed {result['processed']} of {pub_count} events")
    print(f"Benchmark dataset: {stats}")
    print(f"Producer: {pub_count} events in {pub_elapsed:.3f}s ({pub_eps:.1f} events/s)")
    print(
        f"Consumer (validate + window + PG tx + sync Kafka commit): "
        f"{result['processed']} events in {result['elapsed_seconds']:.3f}s "
        f"({result['throughput_eps']:.1f} events/s)"
    )
    print(
        f"Outcomes: accepted={result['accepted']}, late={result['late']}, "
        f"dead_letter={result['dead_letter']}, duplicates_skipped={result['duplicates_skipped']}"
    )


def main() -> None:
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    settings = PipelineSettings.from_env()
    parser = argparse.ArgumentParser(description="Benchmark end-to-end streaming throughput.")
    parser.add_argument("--num-events", type=int, default=2000)
    parser.add_argument("--seed", type=int, default=42)
    args = parser.parse_args()
    run_benchmark(settings, num_events=args.num_events, seed=args.seed)


if __name__ == "__main__":
    main()
