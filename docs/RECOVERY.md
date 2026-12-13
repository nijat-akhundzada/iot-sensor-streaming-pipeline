# Crash Recovery Demonstration

## What Was Tested

The automated integration test [test_pipeline_integration.py](../tests/integration/test_pipeline_integration.py) verifies two runs against live Kafka (`apache/kafka:3.9.0`) and PostgreSQL (`postgres:16-alpine`):

1. **Clean uninterrupted run** (`300` events, `seed=42`, `late_rate=0.08`, `malformed_rate=0.03`).
2. **Crash-and-recover run** on a fresh topic/group:
   - Consumer runs with `SIMULATE_CRASH_AFTER_COMMIT_AT=50`, triggering `os._exit(137)` **after** `conn.commit()` succeeds and **before** `consumer.commit(message=msg, asynchronous=False)`.
   - Test asserts exit code `137`.
   - Consumer restarts with `SIMULATE_CRASH_AFTER_COMMIT_AT=0` (with `session.timeout.ms=6000` and `heartbeat.interval.ms=2000` so Kafka rebalances promptly after the hard kill).
   - Test asserts `duplicates_skipped >= 1` (proving Kafka redelivered the uncommitted offset and PostgreSQL `processed_events` deduplicated it).
   - Test asserts `clean_df.equals(crash_df)`, identical `late_events` count, identical `dead_letter_events` count, and zero mismatches against independent Pandas verification (`verify.py`).

## Actual Output

```text
$ .venv/bin/pytest -v -m integration
============================= test session starts ==============================
platform darwin -- Python 3.12.11, pytest-8.4.2, pluggy-1.7.0
rootdir: <repo>
configfile: pyproject.toml
testpaths: tests
collecting ... collected 24 items / 23 deselected / 1 selected

tests/integration/test_pipeline_integration.py .                         [100%]

====================== 1 passed, 23 deselected in 25.47s =======================
```

## Full Docker Compose Verification

```text
$ REPLAY_SPEED=0.0 docker compose up -d consumer producer
$ docker compose ps
NAME                                       IMAGE                                    COMMAND                  SERVICE    STATUS
iot-sensor-streaming-pipeline-consumer-1   iot-sensor-streaming-pipeline-consumer   "iot-consume"            consumer   Up (healthy)
iot-sensor-streaming-pipeline-kafka-1      apache/kafka:3.9.0                       "/__cacert_entrypoin…"   kafka      Up (healthy)
iot-sensor-streaming-pipeline-postgres-1   postgres:16-alpine                       "docker-entrypoint.s…"   postgres   Up (healthy)

$ .venv/bin/iot-verify --replay-file data/events.jsonl
Expected: windows=125, late=16, dead_letter=9, duplicates_skipped=0
Actual:   windows=125, late=16, dead_letter=9
VERIFICATION PASSED: PostgreSQL matches independent Pandas recomputation exactly.
```

## Finding Fixed During Live Testing

On the first integration run, the restarted consumer waited on Kafka's default 45-second `session.timeout.ms` before rebalancing the single partition from the hard-killed consumer (`os._exit(137)` sends no `LeaveGroupRequest`). Setting `session.timeout.ms=6000` and `heartbeat.interval.ms=2000` in [consumer.py](../src/iot_pipeline/consumer.py#L102-L111) enabled fast rebalance and deterministic duplicate replay recovery.
