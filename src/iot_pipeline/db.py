"""PostgreSQL persistence layer using psycopg 3.

Provides idempotent migrations, persistent watermark state recovery, and
transactional event deduplication combined with idempotent window upserts.
"""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import psycopg

from iot_pipeline.windowing import WindowDecision


def connect(dsn: str) -> psycopg.Connection:
    """Open a PostgreSQL connection with autocommit disabled."""
    return psycopg.connect(dsn, autocommit=False)


def apply_migrations(conn: psycopg.Connection, migrations_dir: Path) -> list[str]:
    """Apply all unapplied *.sql migration files in sorted order."""
    applied: list[str] = []
    with conn.cursor() as cur:
        cur.execute(
            """
            CREATE TABLE IF NOT EXISTS schema_migrations (
                filename TEXT PRIMARY KEY,
                applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
            )
            """
        )
        cur.execute("SELECT filename FROM schema_migrations")
        already_applied = {row[0] for row in cur.fetchall()}

        sql_files = sorted(migrations_dir.glob("*.sql"))
        for sql_file in sql_files:
            if sql_file.name in already_applied:
                continue
            cur.execute(sql_file.read_text(encoding="utf-8"))
            cur.execute(
                "INSERT INTO schema_migrations (filename) VALUES (%s) ON CONFLICT DO NOTHING",
                (sql_file.name,),
            )
            applied.append(sql_file.name)
    conn.commit()
    return applied


def load_watermark(conn: psycopg.Connection, consumer_group: str) -> datetime | None:
    """Load the persisted event-time watermark for consumer_group."""
    with conn.cursor() as cur:
        cur.execute(
            "SELECT watermark FROM pipeline_state WHERE consumer_group = %s",
            (consumer_group,),
        )
        row = cur.fetchone()
    if row is None or row[0] is None:
        return None
    value: datetime = row[0]
    return value.astimezone(UTC)


def _upsert_pipeline_state(
    cur: psycopg.Cursor,
    consumer_group: str,
    watermark: datetime | None,
    kafka_offset: int,
) -> None:
    cur.execute(
        """
        INSERT INTO pipeline_state (consumer_group, watermark, last_offset, updated_at)
        VALUES (%s, %s, %s, NOW())
        ON CONFLICT (consumer_group) DO UPDATE SET
            watermark = CASE
                WHEN pipeline_state.watermark IS NULL THEN EXCLUDED.watermark
                WHEN EXCLUDED.watermark IS NULL THEN pipeline_state.watermark
                ELSE GREATEST(pipeline_state.watermark, EXCLUDED.watermark)
            END,
            last_offset = GREATEST(COALESCE(pipeline_state.last_offset, -1), EXCLUDED.last_offset),
            updated_at = NOW()
        """,
        (consumer_group, watermark, kafka_offset),
    )


def persist_dead_letter(
    conn: psycopg.Connection,
    *,
    consumer_group: str,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
    raw_payload: str,
    failure_reason: str,
    watermark: datetime | None,
) -> bool:
    """Atomically deduplicate and quarantine a malformed message.

    Returns True if newly inserted, False if already processed on a previous attempt.
    """
    dedup_key = f"__invalid__:{kafka_topic}:{kafka_partition}:{kafka_offset}"
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_events (
                event_id, sensor_id, event_time, kafka_topic,
                kafka_partition, kafka_offset, outcome
            )
            VALUES (%s, NULL, NULL, %s, %s, %s, 'dead_letter')
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (dedup_key, kafka_topic, kafka_partition, kafka_offset),
        )
        inserted = cur.fetchone() is not None
        if inserted:
            cur.execute(
                """
                INSERT INTO dead_letter_events (
                    dedup_key, kafka_topic, kafka_partition, kafka_offset,
                    raw_payload, failure_reason
                )
                VALUES (%s, %s, %s, %s, %s, %s)
                ON CONFLICT (dedup_key) DO NOTHING
                """,
                (
                    dedup_key,
                    kafka_topic,
                    kafka_partition,
                    kafka_offset,
                    raw_payload,
                    failure_reason,
                ),
            )
        _upsert_pipeline_state(cur, consumer_group, watermark, kafka_offset)
    conn.commit()
    return inserted


def persist_window_decision(
    conn: psycopg.Connection,
    *,
    consumer_group: str,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
    decision: WindowDecision,
    new_watermark: datetime | None,
) -> bool:
    """Atomically deduplicate and persist a valid event decision.

    In ONE PostgreSQL transaction:
      1. Insert event_id into processed_events (ON CONFLICT DO NOTHING).
      2. If newly inserted:
         - "accepted": upsert into window_aggregates keyed by (sensor_id, window_start).
         - "late": insert into late_events (isolated from window_aggregates).
      3. Advance pipeline_state (watermark + last_offset).

    Returns True if newly applied, False if skipped as a duplicate replay.
    """
    event = decision.event
    with conn.cursor() as cur:
        cur.execute(
            """
            INSERT INTO processed_events (
                event_id, sensor_id, event_time, kafka_topic,
                kafka_partition, kafka_offset, outcome
            )
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (
                event.event_id,
                event.sensor_id,
                event.event_time,
                kafka_topic,
                kafka_partition,
                kafka_offset,
                decision.status,
            ),
        )
        inserted = cur.fetchone() is not None
        if inserted:
            if decision.status == "accepted":
                cur.execute(
                    """
                    INSERT INTO window_aggregates (
                        sensor_id, window_start, window_end,
                        event_count, temp_sum, avg_temperature, updated_at
                    )
                    VALUES (%s, %s, %s, 1, %s, %s, NOW())
                    ON CONFLICT (sensor_id, window_start) DO UPDATE SET
                        event_count = window_aggregates.event_count + 1,
                        temp_sum = window_aggregates.temp_sum + EXCLUDED.temp_sum,
                        avg_temperature = (window_aggregates.temp_sum + EXCLUDED.temp_sum)
                                          / (window_aggregates.event_count + 1),
                        updated_at = NOW()
                    """,
                    (
                        event.sensor_id,
                        decision.window_start,
                        decision.window_end,
                        event.temperature_c,
                        event.temperature_c,
                    ),
                )
            else:
                cur.execute(
                    """
                    INSERT INTO late_events (
                        event_id, sensor_id, event_time, temperature_c,
                        window_start, window_end, watermark_at_arrival,
                        kafka_topic, kafka_partition, kafka_offset
                    )
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (event_id) DO NOTHING
                    """,
                    (
                        event.event_id,
                        event.sensor_id,
                        event.event_time,
                        event.temperature_c,
                        decision.window_start,
                        decision.window_end,
                        decision.watermark_at_arrival,
                        kafka_topic,
                        kafka_partition,
                        kafka_offset,
                    ),
                )
        _upsert_pipeline_state(cur, consumer_group, new_watermark, kafka_offset)
    conn.commit()
    return inserted
