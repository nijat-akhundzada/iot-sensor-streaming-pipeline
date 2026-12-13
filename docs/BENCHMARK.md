# Benchmark Report

## Environment

- **OS:** macOS (Docker Desktop 28.5.1, Compose v2.40.3-desktop.1)
- **Broker:** `apache/kafka:3.9.0` (single-node KRaft, 1 partition)
- **Database:** `postgres:16-alpine` (named volume `pg_data`)
- **Python:** 3.12.11 (`confluent-kafka==2.16.2`, `psycopg==3.3.10`, `pydantic==2.14.4`)
- **Student Parameters:** `M2026200602` (`mod 3 = 2`, `window_size = 120s`, `allowed_lateness = 60s`)

## Measurement Command

```bash
.venv/bin/iot-benchmark --num-events 2000 --seed 42
```

## Actual Measured Results

| Metric | Measured Value |
|---|---|
| Dataset size | `2,000` events (`5` sensors, `5s` interval, `seed=42`) |
| Valid on-time events | `1,858` |
| Valid late (within `60s` allowance) | `57` (`2.85%`) |
| Valid late (beyond `60s` allowance) | `51` (`2.55%`) — total late `5.40%` |
| Malformed events (dead-lettered) | `34` (`1.70%`) |
| **Producer publish throughput** | **`3,754.7 events/s`** (`2,000` events in `0.533s`) |
| **Consumer end-to-end throughput** | **`574.9 events/s`** (`2,000` events in `3.479s`) |
| Outcomes | `accepted=1915`, `late=51`, `dead_letter=34`, `duplicates_skipped=0` |

Raw command output:

```text
2026-12-13 14:17:20,741 INFO Created topic iot.sensor.temperature.bench.1797151640 with 1 partition(s)
2026-12-13 14:17:21,300 INFO Subscribed to topic=iot.sensor.temperature.bench.1797151640 group=iot-window-aggregator-bench-1797151640 window=120s allowed_lateness=60s (student=M2026200602, mod3=2)
2026-12-13 14:17:24,778 INFO Consumer finished: {'accepted': 1915, 'late': 51, 'dead_letter': 34, 'duplicates_skipped': 0, 'processed': 2000, 'elapsed_seconds': 3.4786145420002867, 'throughput_eps': 574.9415394698925}
Benchmark dataset: SimulationStats(total_lines=2000, valid_on_time=1858, valid_late_within_allowance=57, valid_late_beyond_allowance=51, malformed=34)
Producer: 2000 events in 0.533s (3754.7 events/s)
Consumer (validate + window + PG tx + sync Kafka commit): 2000 events in 3.479s (574.9 events/s)
Outcomes: accepted=1915, late=51, dead_letter=34, duplicates_skipped=0
```

## What Limits Throughput

The producer (`3,754.7 events/s`) is **6.5× faster** than the consumer (`574.9 events/s`, `~1.74 ms/event`). The primary bottlenecks are:

1. **Per-message synchronous PostgreSQL commit** (`conn.commit()` in `src/iot_pipeline/db.py` on every event).
2. **Per-message synchronous Kafka offset commit** (`consumer.commit(message=msg, asynchronous=False)` in `src/iot_pipeline/consumer.py` on every event).
3. **Single Kafka partition** (`KAFKA_PARTITIONS=1`), limiting active consumers in the group to one.
4. **Multiple SQL statements per event** (`processed_events` insert, target table write, and `pipeline_state` upsert).

**Highest-leverage optimization:** batch 100–500 messages per PostgreSQL transaction and commit the highest Kafka offset synchronously once per batch, preserving transactional deduplication and at-least-once recovery.
