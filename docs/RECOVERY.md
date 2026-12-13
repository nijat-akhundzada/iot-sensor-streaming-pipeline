# Recovery and Repeated Replay

The integration test uses real Kafka and PostgreSQL and a 304-record file. It includes two identical invalid JSON lines at different positions, one invalid UTF-8 line, and one blank line. The test compares the first pass with independent Pandas expectations, publishes the same file again at new Kafka offsets, then uses a fresh topic and consumer group for the crash run. [Integration test](../tests/integration/test_pipeline_integration.py), [Verifier](../src/iot_pipeline/verify.py)

## Reproduce

Start Kafka and PostgreSQL and run against a disposable database. The test resets the result tables between its clean and crash runs.

```bash
docker compose up -d --wait kafka postgres
docker compose exec -T postgres createdb -U iot_user iot_recovery
POSTGRES_DB=iot_recovery uv run pytest -s -m integration
```

## Observed results

```text
First pass: windows=65, late=12, dead_letter=13
Repeated replay: 304 duplicates
Crash: exit=137 after DB commit at Kafka offset 49
Recovery: 255 records, 1 duplicate, matches clean run
```

The two identical invalid JSON lines each generated a dead letter on the first pass. Replaying the file kept every window row and the late and dead-letter totals unchanged. On restart, Kafka redelivered offset 49, and the consumer skipped it using its committed deduplication state. The other 254 records completed successfully. Recovered window keys, counts, sums, and averages matched the clean run exactly, and late and dead-letter totals matched the independent verifier.

The crash hook in `run_consumer` calls `os._exit(137)` after the PostgreSQL commit and before the synchronous Kafka commit. On startup, the consumer reloads the committed watermark and open accumulators. The dead-letter table stores replay identities independently of the valid-event ledger. Existing quarantined items without replay headers retain their original Kafka-coordinate identities. [Consumer](../src/iot_pipeline/consumer.py), [Persistence](../src/iot_pipeline/db.py), [Migration](../migrations/002_separate_dead_letter_identity.sql)

The fresh-clone Compose run also replayed its default 600-record file twice. Kafka's committed and end offsets both reached 1,200 with zero lag. Pandas matched 125 windows, 18 late records, and 12 dead letters before and after the second publish.
