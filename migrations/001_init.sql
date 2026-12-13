-- 001_init.sql: Initial schema for Real-Time IoT Sensor Streaming Pipeline.
-- Idempotent DDL so migrations can be safely inspected and tracked via schema_migrations.

CREATE TABLE IF NOT EXISTS schema_migrations (
    filename TEXT PRIMARY KEY,
    applied_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Tumbling-window aggregation results per sensor (count and average temperature).
-- Primary key (sensor_id, window_start) supports idempotent upserts.
CREATE TABLE IF NOT EXISTS window_aggregates (
    sensor_id TEXT NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    event_count BIGINT NOT NULL CHECK (event_count > 0),
    temp_sum DOUBLE PRECISION NOT NULL,
    avg_temperature DOUBLE PRECISION NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (sensor_id, window_start),
    CHECK (window_end > window_start)
);

-- Transactional deduplication ledger.
-- Every Kafka message handled by the consumer inserts a row here in the SAME
-- PostgreSQL transaction as its target table write (window_aggregates,
-- late_events, or dead_letter_events) and pipeline_state watermark update.
CREATE TABLE IF NOT EXISTS processed_events (
    event_id TEXT PRIMARY KEY,
    sensor_id TEXT,
    event_time TIMESTAMPTZ,
    kafka_topic TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    outcome TEXT NOT NULL CHECK (outcome IN ('accepted', 'late', 'dead_letter')),
    processed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Malformed or invalid events quarantined with explicit failure reasons.
CREATE TABLE IF NOT EXISTS dead_letter_events (
    id BIGSERIAL PRIMARY KEY,
    dedup_key TEXT NOT NULL UNIQUE,
    kafka_topic TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    raw_payload TEXT NOT NULL,
    failure_reason TEXT NOT NULL,
    failed_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Valid events arriving after their tumbling window has closed
-- (watermark > window_end + allowed_lateness). Never mixed into window_aggregates.
CREATE TABLE IF NOT EXISTS late_events (
    event_id TEXT PRIMARY KEY,
    sensor_id TEXT NOT NULL,
    event_time TIMESTAMPTZ NOT NULL,
    temperature_c DOUBLE PRECISION NOT NULL,
    window_start TIMESTAMPTZ NOT NULL,
    window_end TIMESTAMPTZ NOT NULL,
    watermark_at_arrival TIMESTAMPTZ NOT NULL,
    kafka_topic TEXT NOT NULL,
    kafka_partition INT NOT NULL,
    kafka_offset BIGINT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

-- Persistent event-time watermark and offset checkpoint per consumer group.
CREATE TABLE IF NOT EXISTS pipeline_state (
    consumer_group TEXT PRIMARY KEY,
    watermark TIMESTAMPTZ,
    last_offset BIGINT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_window_aggregates_window_start
    ON window_aggregates (window_start);

CREATE INDEX IF NOT EXISTS idx_late_events_sensor_window
    ON late_events (sensor_id, window_start);

CREATE INDEX IF NOT EXISTS idx_dead_letter_events_offset
    ON dead_letter_events (kafka_topic, kafka_partition, kafka_offset);
