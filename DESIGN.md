# Design Document — Real-Time IoT Sensor Streaming Pipeline

**Student:** Nijat Akhundzada  
**Student ID:** `M2026200602`  
**Window parameters:** `2026200602 mod 3 = 2` → `window_size = 120s`, `allowed_lateness = 60s`

---

## 1. Partition Count, Message Key, and Ordering Guarantee

**Choice:**
- **Partition count:** `1` (`KAFKA_PARTITIONS=1`, enforced in [producer.py](src/iot_pipeline/producer.py#L21-L36))
- **Message key:** `sensor_id` encoded as UTF-8 bytes ([producer.py](src/iot_pipeline/producer.py#L39-L47)); malformed JSON payloads without a valid string `sensor_id` use the sentinel key `b"__malformed__"`.

**Ordering guarantee:**
- Because the topic has **1 partition**, Kafka provides a **total arrival order** across all sensors and all events. That makes event-time watermark progression and independent Pandas verification (`verify.py`) 100% deterministic for a given replay file and seed.
- Using `sensor_id` as the message key also guarantees **per-sensor ordering** automatically if the topic is later scaled to multiple partitions (same `sensor_id` hashes to the same partition).

**Scalability trade-off:**
- A single partition limits consumer parallelism to **one active consumer** in the consumer group and caps throughput at a single broker partition's I/O.
- Scaling horizontally would require increasing `KAFKA_PARTITIONS` (e.g., to match the number of consumer replicas) and switching from a single global watermark to per-partition watermarks (or periodic partition-aligned watermark synchronization). For this single-node streaming pipeline, total ordering and reproducible verification outweigh multi-consumer parallelism.

---

## 2. Crash After Database Commit, Before Kafka Offset Commit

If the consumer is killed (e.g., `SIGKILL` or `os._exit(137)`) **after** the PostgreSQL transaction commits and **before** the Kafka offset is committed ([consumer.py](src/iot_pipeline/consumer.py#L155-L176)):

1. On restart, Kafka redelivers the message from the last committed offset (at-least-once delivery).
2. The consumer loads the persisted watermark from `pipeline_state` ([consumer.py](src/iot_pipeline/consumer.py#L90-L94)).
3. The database write executes inside a single transaction in [db.py](src/iot_pipeline/db.py#L142-L234):
   - First, it attempts `INSERT INTO processed_events ... ON CONFLICT (event_id) DO NOTHING RETURNING event_id` ([db.py](src/iot_pipeline/db.py#L165-L185)).
   - For a replayed event whose transaction already committed, `cur.fetchone()` returns `None` (`inserted = False`).
   - Because `if inserted:` guards both the `window_aggregates` upsert ([db.py](src/iot_pipeline/db.py#L186-L209)) and the `late_events` insert ([db.py](src/iot_pipeline/db.py#L210-L230)), the duplicate is **completely skipped**.
   - Even malformed events without a valid `event_id` are deduplicated using the synthetic key `f"__invalid__:{kafka_topic}:{kafka_partition}:{kafka_offset}"` in `persist_dead_letter` ([db.py](src/iot_pipeline/db.py#L88-L139)).
4. Finally, `consumer.commit(message=msg, asynchronous=False)` ([consumer.py](src/iot_pipeline/consumer.py#L176)) advances the Kafka offset past the already-persisted record.

**Why this is safe:**
- It protects against **double-counting / duplicate dead-letter or late-event rows** after a crash between DB commit and Kafka offset commit.
- It also protects against **data loss** on a crash *before* DB commit, because the uncommitted Kafka offset ensures redelivery.

---

## 3. Window Closing Rule and Late-Event Handling

- The tumbling window `[window_start, window_end)` is computed in pure Python by flooring the UTC epoch timestamp to a multiple of `window_size_seconds = 120` ([windowing.py](src/iot_pipeline/windowing.py#L16-L26)).
- The event-time **watermark** `W` is the maximum `event_time` observed across accepted valid events ([windowing.py](src/iot_pipeline/windowing.py#L114-L115)). It is monotonically non-decreasing and persisted in `pipeline_state`.
- A window is **closed** when `is_window_closed()` evaluates to `True` ([windowing.py](src/iot_pipeline/windowing.py#L93-L97)):
  ```python
  return self.watermark > (window_end + self._allowed_lateness)
  ```
  With `window_size = 120s` and `allowed_lateness = 60s`, a window such as `[00:00:00Z, 00:02:00Z)` closes strictly after `W > 00:03:00Z`.
- **Within allowed lateness** (`W <= window_end + 60s`): the event updates its target window aggregate in `window_aggregates` (incrementing `event_count`, adding to `temp_sum`, and recomputing `avg_temperature`).
- **After window closure** (`W > window_end + 60s`): `process()` returns `status="late"` with `accumulator=None` ([windowing.py](src/iot_pipeline/windowing.py#L104-L112)). The consumer writes the event to the separate `late_events` table ([db.py](src/iot_pipeline/db.py#L210-L230)) along with `watermark_at_arrival`, and **never** discards it or mixes it into `window_aggregates`.

---

## 4. Delivery Guarantee and How to Strengthen It

**Current guarantee:** **At-least-once transport** from Kafka + **effectively-once (idempotent) state updates** in PostgreSQL:
- Producer uses `acks="all"` and `enable.idempotence=True` ([producer.py](src/iot_pipeline/producer.py#L80-L85)), preventing lost or broker-duplicated records during publish retries.
- Consumer disables auto-commit (`enable.auto.commit=False`) and performs a synchronous `consumer.commit(message=msg, asynchronous=False)` **only after** `conn.commit()` succeeds ([consumer.py](src/iot_pipeline/consumer.py#L102-L111), [consumer.py](src/iot_pipeline/consumer.py#L155-L176)).
- PostgreSQL wraps `processed_events` deduplication, target table write (`window_aggregates` upsert, `late_events`, or `dead_letter_events`), and `pipeline_state` watermark update in one atomic transaction.

**What to change to strengthen it further:**
1. **Batch DB transactions + offset commits** to raise throughput while keeping per-batch atomicity (keeping `processed_events` deduplication).
2. **Retention / compaction policy** on `processed_events` (e.g., TTL or partitioning by day) so the deduplication ledger does not grow unboundedly in production.
3. **Multi-partition consumer scaling** with replication factor 3 (`min.insync.replicas=2`) and a dedicated Kafka cluster for broker fault tolerance.
4. **End-to-end Kafka transactional outbox / dead-letter topic** in addition to PostgreSQL `dead_letter_events` if downstream Kafka consumers also need to react to invalid events.
5. **Reconstruct `TumblingWindowAggregator.windows` from `window_aggregates` on startup** (currently PostgreSQL is authoritative for aggregates via atomic delta upsert, while `watermark` is reloaded from `pipeline_state`).
