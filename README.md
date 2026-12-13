# Real-Time IoT Sensor Streaming Pipeline

**Student:** Nijat Akhundzada  
**Student ID:** `M2026200602`  
**Student ID mod 3:** `2` → **Window size:** `120 seconds`, **Allowed lateness:** `60 seconds`

A reproducible, dockerized streaming data pipeline built with Python 3.12, `uv`, Apache Kafka (KRaft), `confluent-kafka`, PostgreSQL 16, `psycopg` 3, Pydantic v2, Pandas, pytest, Ruff, pre-commit, and GitHub Actions.

---

## Architecture

```
Deterministic Simulator (seed=42)
        │  writes JSONL (late + malformed faults injected)
        ▼
  /data/events.jsonl (Compose replay volume)
        │  replayed at configurable speed (key = sensor_id, 1 partition)
        ▼
  Apache Kafka (KRaft) ── topic: iot.sensor.temperature
        │  manual commit AFTER DB transaction succeeds
        ▼
  Python Consumer
   ├─ Pydantic v2 validation ──────────────► PostgreSQL: dead_letter_events
   ├─ Pure-Python tumbling window (120s)
   │    ├─ Watermark closed (> end + 60s) ─► PostgreSQL: late_events
   │    └─ Open / within allowance ────────► PostgreSQL: window_aggregates
   └─ Same DB transaction:
        ├─ processed_events (valid event_id deduplication)
        └─ pipeline_state   (persisted event-time watermark & last offset)
```

- Pure windowing & watermark logic lives in [src/iot_pipeline/windowing.py](src/iot_pipeline/windowing.py) with **zero Kafka or PostgreSQL dependencies**.
- Detailed answers to the four assignment design questions (with exact file and line citations) are in [DESIGN.md](DESIGN.md).

---

## Student-ID Derived Window Settings

| Student ID | Numeric Portion | `id mod 3` | Window Size | Allowed Lateness |
|---|---|---|---|---|
| `M2026200602` | `2026200602` | `2` | `120s` | `60s` |

Computed dynamically in [src/iot_pipeline/config.py](src/iot_pipeline/config.py) (`derive_window_config`).

---

## Event Source & Fields

A deterministic synthetic temperature sensor simulator ([src/iot_pipeline/simulator.py](src/iot_pipeline/simulator.py)) emits readings for `sensor-001`..`sensor-005` using a smooth diurnal sine wave plus seeded noise.

| Field | Type | Description |
|---|---|---|
| `event_id` | `string` | Deterministic UUIDv5 derived from `(seed, seq)` |
| `sensor_id` | `string` | Entity identifier (`^[A-Za-z0-9._-]+$`), also Kafka message key |
| `event_time` | `datetime` | Timezone-aware ISO-8601 UTC timestamp |
| `temperature_c` | `float` | Finite temperature reading in `[-50.0, 100.0]` °C |

The default 600-record stream (seed 42) has 552 on-time readings, 18 out-of-order readings within the allowance, 18 after window closure, and 12 malformed records. That is 6% out of order and 2% malformed. The simulator selects seeded, non-overlapping quotas and constructs delayed timestamps relative to the emitted watermark. Pandas and PostgreSQL agree on 125 aggregate windows, 18 late records, and 12 dead letters.

---

## Validation Rules

Implemented in [src/iot_pipeline/models.py](src/iot_pipeline/models.py):
- Valid UTF-8 bytes and a JSON object. Blank lines, invalid encoding, and invalid JSON are quarantined.
- Strict schema (`extra="forbid"`): no unknown fields allowed.
- `event_id`: non-empty string (max 128 chars) without NUL bytes.
- `sensor_id`: non-empty string matching `^[A-Za-z0-9._-]+$` (max 64 chars).
- `event_time`: valid ISO-8601 timestamp **with timezone offset** (normalized to UTC).
- `temperature_c`: finite JSON number within `[-50.0, 100.0]`.

Invalid records are **never dropped** and **never crash the consumer**; each is quarantined in `dead_letter_events` with its raw payload and explicit `failure_reason`.

---

## PostgreSQL Schema

Defined in [migrations/001_init.sql](migrations/001_init.sql) and [migrations/002_separate_dead_letter_identity.sql](migrations/002_separate_dead_letter_identity.sql).

| Table | Purpose | Primary / Unique Key |
|---|---|---|
| `window_aggregates` | Tumbling-window `event_count`, `temp_sum`, `avg_temperature` per sensor | `(sensor_id, window_start)` |
| `processed_events` | Transactional ledger for valid events (`accepted` / `late`) | `event_id` |
| `dead_letter_events` | Malformed payloads with explicit `failure_reason` | `id` (PK), `dedup_key` (UNIQUE) |
| `late_events` | Valid events arriving after `watermark > window_end + 60s` | `event_id` |
| `pipeline_state` | Persisted event-time watermark and last newly applied offset per consumer group | `consumer_group` |
| `schema_migrations` | Applied SQL migrations ledger | `filename` |

---

## Delivery Approach

- **At-least-once Kafka delivery** (`acks="all"`, `enable.idempotence=True`, `enable.auto.commit=False`).
- Python computes count, sum, and average in [windowing.py](src/iot_pipeline/windowing.py). [db.py](src/iot_pipeline/db.py) persists these absolute values with an idempotent upsert in the same transaction as the valid-event ledger and checkpoint.
- Malformed records use the replay file SHA-256 and physical line index as their identity. Direct Kafka messages without a replay header use their Kafka coordinates. The same file can be copied or replayed at new offsets, and identical malformed lines at different positions still produce separate dead letters.
- **Manual synchronous Kafka offset commit** strictly after `conn.commit()` succeeds.
- See [DESIGN.md](DESIGN.md) for the full failure-mode analysis.

---

## Quick Start

### 1. Start and verify the full pipeline

```bash
cp .env.example .env
docker compose up -d --build
docker compose wait producer
docker compose ps -a
docker compose cp producer:/data/events.jsonl data/events.jsonl
uv sync --python 3.12 --frozen --dev
uv run iot-verify --replay-file data/events.jsonl
```

Kafka, PostgreSQL, and the consumer have healthchecks. The producer is a one-shot job whose exit code reports replay completion. Kafka, PostgreSQL, and the replay file use named volumes. Both application containers run as the non-root `app` user. If verification runs before the consumer drains the last messages, check the group's **LAG** and rerun once it reaches zero.

```bash
docker compose exec kafka /opt/kafka/bin/kafka-consumer-groups.sh   --bootstrap-server kafka:9092 --describe --group iot-window-aggregator
```

Run `docker compose run --rm producer` to replay the same file again. The verifier compares every window key, count, sum, and average, and checks late and dead-letter totals. It parses the file independently of the consumer and uses Pandas for grouped aggregation.

### 2. Run the same checks as CI

```bash
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -m "not integration"
```

### 3. Run integration and measure throughput

Create a disposable database on the Compose PostgreSQL instance. The integration test and benchmark reset its result tables. Run each command serially.

```bash
docker compose exec -T postgres createdb -U iot_user iot_validation
POSTGRES_DB=iot_validation uv run pytest -s -m integration
POSTGRES_DB=iot_validation uv run iot-benchmark --num-events 2000 --seed 42
```

For a separate Compose project alongside a running stack, set `KAFKA_HOST_PORT` and `POSTGRES_HOST_PORT` when starting Compose. For host CLIs, set `KAFKA_BOOTSTRAP_SERVERS` and `POSTGRES_PORT` to those published ports. If you change the example credentials, export the matching values for host CLIs as well.

In the 10,000-record trial, the producer published **16,955.0 records/s** and the consumer processed **473.4 records/s**. The benchmark publishes at full speed and then measures the consumer draining the topic. The consumer commits PostgreSQL and Kafka synchronously per record on one partition. [Benchmark](docs/BENCHMARK.md), [Recovery](docs/RECOVERY.md)

---

## Engineering Practices & CI

- Feature branch workflow, conventional atomic commits, no force-push to `main`.
- Pre-commit hooks configured in [.pre-commit-config.yaml](.pre-commit-config.yaml).
- Pull-request-triggered GitHub Actions CI in [.github/workflows/ci.yml](.github/workflows/ci.yml) running Ruff lint, Ruff format check, and unit tests.
- Secrets are excluded via `.gitignore`; only `.env.example` with non-production defaults is tracked.

---

## AI-Use Disclosure

AI assistance was used as an implementation and debugging aid while building this repository. Every module, SQL migration, test, and configuration file is kept minimal, modular, and thoroughly explained in `README.md` and `DESIGN.md` so the author can review, understand, and explain every line committed.
