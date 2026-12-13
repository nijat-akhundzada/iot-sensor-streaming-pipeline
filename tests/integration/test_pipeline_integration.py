"""End-to-end integration tests requiring running Kafka and PostgreSQL services."""

from __future__ import annotations

import os
import subprocess
import sys
import time
from pathlib import Path

import pytest

from iot_pipeline.config import PipelineSettings, derive_window_config
from iot_pipeline.consumer import run_consumer
from iot_pipeline.db import apply_migrations, connect
from iot_pipeline.producer import replay_file_to_kafka
from iot_pipeline.simulator import generate_events, write_events_jsonl
from iot_pipeline.verify import (
    compare_results,
    compute_expected_from_replay,
    fetch_actual_from_postgres,
)


def _reset_tables(dsn: str, migrations_dir: Path) -> None:
    conn = connect(dsn)
    try:
        apply_migrations(conn, migrations_dir)
        with conn.cursor() as cur:
            cur.execute(
                "TRUNCATE window_aggregates, processed_events, late_events, "
                "dead_letter_events, pipeline_state"
            )
        conn.commit()
    finally:
        conn.close()


@pytest.mark.integration
def test_end_to_end_pipeline_and_crash_recovery(tmp_path: Path):
    base = PipelineSettings.from_env()
    suffix = int(time.time() * 1000)
    replay_file = tmp_path / "events.jsonl"

    lines, stats = generate_events(
        num_events=300,
        num_sensors=5,
        interval_seconds=5,
        seed=42,
        late_rate=0.08,
        malformed_rate=0.03,
        window_size_seconds=base.window.window_size_seconds,
        allowed_lateness_seconds=base.window.allowed_lateness_seconds,
    )
    write_events_jsonl(replay_file, lines)
    assert stats.valid_late_beyond_allowance > 0
    assert stats.malformed > 0

    # --- 1. Clean uninterrupted run ---
    clean_topic = f"iot.test.clean.{suffix}"
    clean_group = f"iot-test-clean-{suffix}"
    clean_settings = PipelineSettings(
        student_name=base.student_name,
        student_id=base.student_id,
        window=derive_window_config(base.student_id),
        kafka_bootstrap_servers=base.kafka_bootstrap_servers,
        kafka_topic=clean_topic,
        kafka_partitions=1,
        kafka_consumer_group=clean_group,
        postgres_host=base.postgres_host,
        postgres_port=base.postgres_port,
        postgres_db=base.postgres_db,
        postgres_user=base.postgres_user,
        postgres_password=base.postgres_password,
        replay_file=replay_file,
        migrations_dir=base.migrations_dir,
        simulate_crash_after_commit_at=0,
    )
    _reset_tables(clean_settings.postgres_dsn, clean_settings.migrations_dir)
    replay_file_to_kafka(
        bootstrap_servers=clean_settings.kafka_bootstrap_servers,
        topic=clean_topic,
        replay_file=replay_file,
        num_partitions=1,
        replay_speed=0.0,
    )
    run_consumer(clean_settings, max_messages=len(lines), idle_exit_seconds=10.0)

    expected = compute_expected_from_replay(
        replay_file,
        window_size_seconds=clean_settings.window.window_size_seconds,
        allowed_lateness_seconds=clean_settings.window.allowed_lateness_seconds,
    )
    clean_df, clean_late, clean_dead = fetch_actual_from_postgres(clean_settings.postgres_dsn)
    assert compare_results(expected, clean_df, clean_late, clean_dead) == []

    # --- 2. Crash AFTER DB commit and BEFORE Kafka offset commit, then recover ---
    crash_topic = f"iot.test.crash.{suffix}"
    crash_group = f"iot-test-crash-{suffix}"
    _reset_tables(base.postgres_dsn, base.migrations_dir)
    replay_file_to_kafka(
        bootstrap_servers=base.kafka_bootstrap_servers,
        topic=crash_topic,
        replay_file=replay_file,
        num_partitions=1,
        replay_speed=0.0,
    )

    env = os.environ.copy()
    env.update(
        {
            "KAFKA_BOOTSTRAP_SERVERS": base.kafka_bootstrap_servers,
            "KAFKA_TOPIC": crash_topic,
            "KAFKA_CONSUMER_GROUP": crash_group,
            "POSTGRES_HOST": base.postgres_host,
            "POSTGRES_PORT": str(base.postgres_port),
            "POSTGRES_DB": base.postgres_db,
            "POSTGRES_USER": base.postgres_user,
            "POSTGRES_PASSWORD": base.postgres_password,
            "SIMULATE_CRASH_AFTER_COMMIT_AT": "50",
        }
    )
    proc = subprocess.run(
        [sys.executable, "-m", "iot_pipeline.consumer", "--idle-exit-seconds", "10"],
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 137

    recover_settings = PipelineSettings(
        student_name=base.student_name,
        student_id=base.student_id,
        window=derive_window_config(base.student_id),
        kafka_bootstrap_servers=base.kafka_bootstrap_servers,
        kafka_topic=crash_topic,
        kafka_partitions=1,
        kafka_consumer_group=crash_group,
        postgres_host=base.postgres_host,
        postgres_port=base.postgres_port,
        postgres_db=base.postgres_db,
        postgres_user=base.postgres_user,
        postgres_password=base.postgres_password,
        replay_file=replay_file,
        migrations_dir=base.migrations_dir,
        simulate_crash_after_commit_at=0,
    )
    recovery_stats = run_consumer(recover_settings, idle_exit_seconds=15.0)
    assert recovery_stats["duplicates_skipped"] >= 1

    crash_df, crash_late, crash_dead = fetch_actual_from_postgres(recover_settings.postgres_dsn)
    assert compare_results(expected, crash_df, crash_late, crash_dead) == []
    assert clean_late == crash_late
    assert clean_dead == crash_dead
    assert clean_df.equals(crash_df)
