# Throughput Benchmark

Measured on December 13, 2026 on an Apple Silicon Mac with Docker Desktop, Kafka 3.9.0 in single-node KRaft mode, and PostgreSQL 16 on a named volume. The host ran Python 3.12.11 with confluent-kafka 2.16.2, psycopg 3.3.10, and Pandas 2.3.3. Both reported trials started after the default replay had drained.

## Reproduce

Use a disposable database. The benchmark truncates its result tables, then publishes at full speed to a new single-partition topic and drains it with a new consumer group. The data uses seed 42, five sensors, a five-second simulation interval, 120-second windows, and 60 seconds of allowed lateness. [Benchmark driver](../src/iot_pipeline/benchmark.py)

```bash
docker compose up -d --wait kafka postgres
docker compose exec -T postgres createdb -U iot_user iot_bench
POSTGRES_DB=iot_bench uv run iot-benchmark --num-events 2000 --seed 42
POSTGRES_DB=iot_bench uv run iot-benchmark --num-events 10000 --seed 42
```

## Measured results

| Records | Publish time | Producer records/s | Consumer time | Consumer records/s | Accepted / late / dead letter |
|---:|---:|---:|---:|---:|---:|
| 2,000 | 0.534 s | 3,747.2 | 4.935 s | 405.3 | 1,900 / 60 / 40 |
| 10,000 | 0.590 s | 16,955.0 | 21.126 s | 473.4 | 9,500 / 300 / 200 |

Both trials processed every published record with zero duplicates. The simulator injected 6% out-of-order records, half within the allowance and half after closure, plus 2% malformed records.

The publish timer includes the producer flush and broker acknowledgements. The consumer timer includes polling and group startup, validation, Python aggregation, PostgreSQL writes and synchronous Kafka offset commits. The two stages are measured separately at different dataset sizes. Each row is a single observed trial.

The consumer is the slower stage. Each newly processed message requires database statements and a synchronous database commit followed by a synchronous Kafka offset commit. A single Kafka partition limits the group to one active reader. These are architectural constraints inferred from the code path. The benchmark reports whole-stage rates and does not time each operation individually. [Consumer loop](../src/iot_pipeline/consumer.py#L162), [PostgreSQL writes](../src/iot_pipeline/db.py#L195)
