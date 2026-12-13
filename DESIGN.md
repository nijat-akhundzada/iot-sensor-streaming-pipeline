# Design Document — Real-Time IoT Sensor Streaming Pipeline

**Student** Nijat Akhundzada
**Student ID** `M2026200602`
**Parameters** `2026200602 mod 3 = 2`, 120-second windows and 60 seconds of allowed lateness.

## 1. Why one partition and a sensor key?

One Kafka partition preserves the arrival order of the entire replay, including interleaved sensors and malformed records. This gives the pipeline one reproducible event-time watermark. The producer creates or checks a single-partition topic and keys events by UTF-8 `sensor_id`. Records without a readable sensor ID use the malformed-record sentinel. The sensor key preserves per-sensor ordering if a future design partitions by sensor. Scaling out would require a different watermark and ordering strategy. [Producer topic creation](src/iot_pipeline/producer.py#L22), [Replay and key assignment](src/iot_pipeline/producer.py#L78)

## 2. What happens if the consumer dies between the database and Kafka commits?

Kafka redelivers from the last committed offset. The consumer acquires a database-scoped advisory lock and restores the watermark and still-open window accumulators from PostgreSQL. It checks the valid-event ledger before calling the Python aggregator. The database then commits the ledger entry, result, and checkpoint together. For malformed records, the dead-letter unique key guards the insert. A failed SQL transaction leaves Kafka's offset uncommitted and the consumer exits, so the next process reloads committed state. [Consumer](src/iot_pipeline/consumer.py), [Persistence](src/iot_pipeline/db.py)

The synchronous Kafka commit in `run_consumer` follows the return of `_handle_message`, after PostgreSQL commits. The crash hook exits between those two operations. Kafka coordinates cover redelivery without a replay header, including legacy quarantined records at their original offsets. Newly produced replay records carry the SHA-256 of the file bytes plus the physical line index, which also covers replay at new offsets. Historical rows written without replay metadata only have their original Kafka identity. [Crash hook and offset commit](src/iot_pipeline/consumer.py#L193), [Replay identity](src/iot_pipeline/producer.py#L68), [Recovery evidence](docs/RECOVERY.md)

## 3. How does a window close, and what happens to late events?

Python floors the UTC event timestamp to the start of the half-open tumbling window. The watermark is the maximum event time among accepted unique valid readings. A window closes when the watermark is strictly greater than its end plus the configured allowance. At equality, an event for that window can still update the accumulator. An event after closure goes to `late_events` with the arrival watermark. Python evicts closed accumulators and uses the watermark to classify later arrivals. PostgreSQL keeps the resulting historical aggregates. [Windowing](src/iot_pipeline/windowing.py#L112), [Persistence](src/iot_pipeline/db.py), [Window tests](tests/unit/test_windowing.py)

## 4. What delivery guarantee does the pipeline provide, and how could it improve?

Kafka transport is at least once. The producer uses `acks=all` and idempotent retries. The consumer commits Kafka offsets after the database write and deduplicates valid events by event ID and malformed events by replay identity. PostgreSQL upserts the absolute count, sum, and average computed by Python. The database lock keeps the in-memory window snapshot under a single writer across consumer processes. [Producer](src/iot_pipeline/producer.py), [Consumer](src/iot_pipeline/consumer.py), [Persistence](src/iot_pipeline/db.py)

A replicated broker with suitable minimum in-sync replicas would improve availability. Batching ordered events and committing one SQL transaction and one Kafka offset per batch would reduce round trips while retaining recovery through the deduplication ledger. The ledger must cover the full supported redelivery and replay horizon. [Benchmark](docs/BENCHMARK.md)
