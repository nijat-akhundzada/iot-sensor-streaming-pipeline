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
  data/events.jsonl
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
        ├─ processed_events (event_id PK deduplication)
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

Default seeded run (`seed=42`, `num_events=600`, `late_rate=0.06`, `malformed_rate=0.02`):
- `total_lines=600`
- `valid_on_time=560`
- `valid_late_within_allowance=15` (2.50%)
- `valid_late_beyond_allowance=16` (2.67%) — total late = `31` (**5.17%**, meets ≥5% requirement)
- `malformed=9` (**1.50%**, meets ≥1% requirement)
- Independent Pandas expectations: `windows=125`, `late=16`, `dead_letter=9`

---

## Validation Rules

Implemented in [src/iot_pipeline/models.py](src/iot_pipeline/models.py):
- Valid UTF-8 bytes and valid JSON object (non-object JSON rejected).
- Strict schema (`extra="forbid"`): no unknown fields allowed.
- `event_id`: non-empty string (max 128 chars).
- `sensor_id`: non-empty string matching `^[A-Za-z0-9._-]+$` (max 64 chars).
- `event_time`: valid ISO-8601 timestamp **with timezone offset** (normalized to UTC).
- `temperature_c`: finite float within `[-50.0, 100.0]`.

Invalid records are **never dropped** and **never crash the consumer**; each is quarantined in `dead_letter_events` with its raw payload and explicit `failure_reason`.

---

## PostgreSQL Schema

Defined in [migrations/001_init.sql](migrations/001_init.sql):

| Table | Purpose | Primary / Unique Key |
|---|---|---|
| `window_aggregates` | Tumbling-window `event_count`, `temp_sum`, `avg_temperature` per sensor | `(sensor_id, window_start)` |
| `processed_events` | Transactional deduplication ledger (`accepted` / `late` / `dead_letter`) | `event_id` |
| `dead_letter_events` | Malformed payloads with explicit `failure_reason` | `id` (PK), `dedup_key` (UNIQUE) |
| `late_events` | Valid events arriving after `watermark > window_end + 60s` | `event_id` |
| `pipeline_state` | Persisted event-time watermark & `last_offset` per consumer group | `consumer_group` |
| `schema_migrations` | Applied SQL migrations ledger | `filename` |

---

## Delivery Approach

- **At-least-once Kafka delivery** (`acks="all"`, `enable.idempotence=True`, `enable.auto.commit=False`).
- **Transactional deduplication & idempotent upserts** in PostgreSQL (`processed_events` + target write + `pipeline_state` in a single transaction).
- **Manual synchronous Kafka offset commit** strictly after `conn.commit()` succeeds.
- See [DESIGN.md](DESIGN.md) for the full failure-mode analysis.

---

## Quick Start

### 1. Start the full pipeline with Docker Compose

```bash
cp .env.example .env
docker compose up --build
```

Services include healthchecks (`kafka`, `postgres`, `consumer`) and named volumes (`kafka_data`, `pg_data`, `replay_data`). Both application containers run as a non-root user (`app`) built via a multi-stage `Dockerfile`.

### 2. Run local checks (no Docker required)

```bash
uv sync --python 3.12 --dev
uv run ruff check src tests
uv run ruff format --check src tests
uv run pytest -m "not integration"
```

### 3. Run independent Pandas verification, integration tests, and benchmark

With Kafka and PostgreSQL running (`docker compose up -d kafka postgres`):

```bash
uv run iot-verify --replay-file data/events.jsonl
uv run pytest -m integration
uv run iot-benchmark --num-events 2000 --seed 42
```

See [docs/BENCHMARK.md](docs/BENCHMARK.md) and [docs/RECOVERY.md](docs/RECOVERY.md) for the actual measured benchmark (`3,754.7 events/s` producer, `574.9 events/s` consumer) and verified crash-recovery test output.

---

## Engineering Practices & CI

- Feature branch workflow (`feat/streaming-pipeline`), conventional atomic commits, no force-push to `main`.
- Pre-commit hooks configured in [.pre-commit-config.yaml](.pre-commit-config.yaml).
- Pull-request-triggered GitHub Actions CI in [.github/workflows/ci.yml](.github/workflows/ci.yml) running Ruff lint, Ruff format check, and unit tests.
- Secrets are excluded via `.gitignore`; only `.env.example` with non-production defaults is tracked.

---

## AI-Use Disclosure

AI assistance was used as an implementation and debugging aid while building this repository. Every module, SQL migration, test, and configuration file is kept minimal, modular, and thoroughly explained in `README.md` and `DESIGN.md` so the author can review, understand, and explain every line committed.
