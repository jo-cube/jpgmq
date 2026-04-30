# jpgmq — Product Requirements Document

**Version:** 1.1  
**Status:** Draft  
**Last Updated:** 2026-05-01

---

## 1. Purpose

jpgmq is a Kotlin library that implements Kafka-compatible messaging semantics on top of PostgreSQL 17. It is intended for teams that need a durable, ordered, partitioned message queue with consumer group semantics but cannot or do not want to operate a Kafka cluster. jpgmq trades raw throughput for operational simplicity — a single Postgres instance that the team already runs becomes the message broker.

---

## 2. Background and Motivation

Apache Kafka is the de-facto standard for durable, partitioned, high-throughput messaging. However, it introduces significant operational overhead: a ZooKeeper or KRaft cluster, broker nodes, topic replication configuration, and a separate monitoring stack. For workloads that do not need Kafka-tier throughput (hundreds of thousands of messages per second), this overhead is hard to justify.

PostgreSQL already provides durability, transactions, ordered storage, and rich concurrency primitives. jpgmq builds a thin, idiomatic Kotlin layer over these primitives to deliver the Kafka programming model without the infrastructure cost.

---

## 3. Goals

- Provide producers and consumers with an API that maps directly to familiar Kafka concepts: topics, partitions, offsets, consumer groups, and manual offset commits.
- Store all message data and metadata in a single PostgreSQL 17 database using standard SQL — no extensions required.
- Be as performant as the Postgres storage engine allows within a single-node deployment.
- Be embeddable as a library dependency — no separate broker process to deploy or operate.
- Support compacted and non-compacted topics, tombstones, and configurable retention.
- Integrate natively with OpenTelemetry for distributed tracing and metrics, with trace context propagated across producer/consumer boundaries via message headers.
- Manage library metadata schema via Flyway, with the first application instance to start applying migrations.

---

## 4. Non-Goals (v1)

- Matching Kafka throughput or sub-millisecond latency.
- Multi-node / distributed Postgres (Citus, Patroni failover, etc.) — single primary only.
- Exactly-once delivery semantics.
- Multi-topic subscriptions within a single consumer instance.
- Schema registry or message serialisation format enforcement.
- Consumer group coordination across multiple databases.
- Rolling upgrade compatibility between v1 and v2 of the library running simultaneously against the same schema.
- Kafka protocol wire compatibility (not a drop-in network replacement).
- Automatic topic or consumer group creation — both are explicit operations.
- Dead-letter queues, retry mechanisms, or poison pill handling.

---

## 5. Personas

**Application Developer** — embeds jpgmq as a library dependency. Writes producers and consumers in Kotlin. Wants a familiar Kafka-like API without standing up additional infrastructure.

**Platform / DevOps Engineer** — owns the Postgres instance. Needs visibility into consumer lag, partition assignments, and retention behaviour. Does not want to manage a separate message broker.

---

## 6. Functional Requirements

### 6.1 Topics

- FR-01: A topic is a named, ordered, partitioned log stored as a declaratively partitioned PostgreSQL table.
- FR-02: Topics must be explicitly created via `createTopic()` before any producer or consumer references them. Producing to or consuming from a non-existent topic is an error.
- FR-03: Each topic has a configurable partition count (default: 4), a compaction flag, and an optional retention period in milliseconds. Partition count is fixed at creation time and cannot be changed.
- FR-04: Topic DDL (tables, sequences, indexes) is managed dynamically by the `TopicAdmin` component using `IF NOT EXISTS` guards, protected by a per-topic advisory lock. Topic DDL is NOT managed by Flyway because the number of topics and partition counts is not known at build time.
- FR-05: For compacted topics, a retention period applies specifically to tombstone records. For non-compacted topics, the retention period applies to all records.
- FR-06: Topic creation is idempotent. Concurrent `createTopic()` calls for the same topic block on a per-topic advisory lock and proceed sequentially; each uses `IF NOT EXISTS` DDL so only the first call creates physical objects. If the topic already exists, the call is a no-op and the existing configuration is preserved regardless of the parameters in the subsequent call — the first `createTopic()` wins.

### 6.2 Producers

- FR-07: A producer writes messages to a topic. Each message has an optional key (byte array), a value (byte array, null for tombstones), and optional headers (key-value string pairs).
- FR-08: Partition selection uses Murmur3 on the key. Null-key messages are assigned to a partition using `ThreadLocalRandom`.
- FR-09: Each partition has its own monotonically increasing offset sequence. Offsets are unique and ordered within a partition but may have gaps (due to rolled-back transactions).
- FR-10: Producers support single-message and batch writes. Batch writes flush as a single transaction.
- FR-11: Producers support async batching via Kotlin coroutines: accumulate up to N messages or until T milliseconds elapse, then flush. On close, the batch accumulator stops accepting new records, completes any in-flight flush, flushes any remaining buffered records, and waits for completion before returning. Close is a suspending operation.
- FR-12: For compacted topics, producing a message with a given key atomically inserts the new record and deletes all prior records with the same key in the same partition within the same transaction.
- FR-13: Producing a null value constitutes a tombstone. Compaction deletion of prior records for that key still fires. The tombstone itself persists until the retention job removes it.
- FR-14: Producer failures (transaction rollback) surface as exceptions. Retry is the caller's responsibility. Burned sequence values (gaps in offsets) are acceptable and documented.
- FR-15: Producers register each in-flight offset in a watermark table BEFORE the main produce transaction begins (auto-committed, immediately visible to other sessions). The in-flight entry is deleted INSIDE the main produce transaction so it disappears atomically on commit. If the transaction rolls back, the stale in-flight entry remains until cleaned by the retention job's inflight GC pass (entries older than 30 seconds are eligible for cleanup; actual removal depends on the retention job run interval — see FR-40).
- FR-16: For batch produces, a single in-flight entry is registered per partition touched by the batch, using the minimum offset for that partition. This blocks consumers from reading any offset in the batch until it commits.

### 6.3 Consumers

- FR-17: A consumer belongs to exactly one consumer group and subscribes to exactly one topic.
- FR-18: Multiple consumer instances may belong to the same group. Each partition is assigned to at most one consumer instance within a group at any time.
- FR-19: Consumers use a poll-based API. The caller drives the poll loop.
- FR-20: Each poll returns a batch of records up to a configurable maximum per partition, read sequentially by offset from the consumer's last committed position.
- FR-21: Consumers never read past the safe watermark — the minimum unacknowledged in-flight producer offset minus one for that partition.
- FR-22: Offset commits are manual. The caller explicitly commits after processing a batch. The committed offset represents the highest offset the caller has fully processed for a partition. Committed offsets are monotonically non-decreasing: committing an offset less than or equal to the current committed offset is a no-op (not an error).
- FR-23: On restart or crash recovery, the consumer resumes from the last committed offset (at-least-once delivery).
- FR-24: When a consumer group is created, the starting offset for each partition is initialized at creation time (not deferred to first poll). The group's `initial_offset` configuration determines the behavior:
  - `earliest`: the consumer reads all existing and future records from the beginning of each partition (committed offset initialized to -1).
  - `latest` (default): the consumer reads only records produced after the group was created. For an empty partition (no offsets ever allocated), the first record produced will still be visible.
- FR-25: The consumer poll has a configurable timeout (`pollTimeoutMs`, consumer-level config). If no records are available across any assigned partition, poll returns an empty list after the timeout elapses.

### 6.4 Consumer Groups and Rebalancing

- FR-26: Consumer groups must be explicitly created via `createConsumerGroup()` before any consumer can join them. A consumer that references a non-existent group receives an error.
- FR-27: Partition assignment uses a sticky round-robin strategy. On rebalance, existing assignments are preserved where possible; only freed partitions are redistributed.
- FR-28: When a consumer joins a group, assignment is delayed by a configurable window (`rebalance_delay_ms`, default 500ms) to allow other instances starting concurrently to join the same rebalance round.
- FR-29: Partition exclusivity is enforced by PostgreSQL session-scoped advisory locks. A consumer holds an advisory lock for each assigned partition. If the connection drops, the lock is released automatically by Postgres.
- FR-30: Consumers write heartbeats to a membership table at a configurable interval. Stale heartbeats (beyond `session_timeout_ms`) signal that a member has left and trigger a rebalance attempt.
- FR-31: On graceful shutdown, a consumer deletes its membership record and releases its advisory locks, triggering an immediate rebalance without waiting for heartbeat timeout.
- FR-32: During a rebalance (member status = `joining`), affected consumers pause fetching until assignment is finalised.
- FR-33: Rebalance coordination is performed by whichever consumer wins a rebalance advisory lock. The rebalance epoch increments on each rebalance to detect and discard stale assignment results.
- FR-34: Multiple consumers may simultaneously detect a stale member and attempt to rebalance. The rebalance advisory lock serializes these attempts; only the lock holder executes the rebalance.
- FR-35: After a rebalance completes, all group members — not just the member that triggered the rebalance — must detect the new assignment and adjust accordingly. Members whose partitions are revoked must release advisory locks and stop fetching; members gaining new partitions must acquire advisory locks and start fetching. Detection is mediated by the rebalance epoch stored in the membership table: each member compares its local epoch against the database epoch during its heartbeat cycle and triggers re-application when a mismatch is detected.

### 6.5 Compaction and Retention

- FR-36: Superseded records for compacted topics are deleted inline at produce time within the same transaction as the insert.
- FR-37: A background retention job runs per partition, elected via advisory lock so only one instance per partition runs it. Retention jobs are started by the consumer that is assigned a given partition.
- FR-38: For non-compacted topics with a retention period set, the job deletes records older than `retention_ms`.
- FR-39: For compacted topics, the job deletes tombstone records older than `retention_ms`.
- FR-40: The retention job also cleans up abandoned in-flight watermark entries (producer crashed or rolled back mid-transaction). Entries older than 30 seconds are eligible for cleanup. Because the retention job runs periodically (default: every 60 seconds), the actual time until an abandoned entry is removed may be up to the inflight GC threshold (30s) plus one retention job interval (default 60s), for a worst-case total of approximately 90 seconds with default settings.

### 6.6 Observability

- FR-41: The library emits OpenTelemetry metrics via the OTel Java SDK. The OTel Java agent provides automatic JDBC instrumentation; the library adds domain-level metrics on top.
- FR-42: Required metrics: consumer lag per (group, topic, partition), produce latency (histogram), batch size (histogram), rebalance count (counter), poll latency (histogram).
- FR-43: The library exposes a `lag()` API that returns the current consumer lag per partition for a given group without requiring the caller to query Postgres directly.
- FR-44: Distributed traces span producer and consumer boundaries. The OTel trace context is serialised into the `headers` JSONB column of each message at produce time using the `_otel_` key prefix (specifically `_otel_traceparent` and `_otel_tracestate` per W3C Trace Context). At consume time, the context is extracted and used to create a child span.
- FR-45: All internal logging uses SLF4J.

---

## 7. Non-Functional Requirements

- NFR-01: The library must not start any threads or coroutines without the caller's awareness. A default internal `CoroutineScope` is provided but callers may supply their own. Background jobs (heartbeat, retention) are documented as running within this scope.
- NFR-02: The caller provides connection parameters (JDBC URL) or a `javax.sql.DataSource`. The library creates its own internal HikariCP connection pool for pooled operations. Pinned connections (for advisory-lock-holding consumers) are acquired separately from the pool and held for the lifetime of the consumer's partition assignment — they are not returned to the pool.
- NFR-03: Library-internal metadata tables (`pgmq_*`) are managed by Flyway. The library applies pending migrations on first use via `JpgmqClient.Builder.build()`, guarded by Flyway's built-in schema lock to prevent races in multi-instance deployments.
- NFR-04: Topic creation uses `CREATE TABLE IF NOT EXISTS` and `CREATE SEQUENCE IF NOT EXISTS` throughout, guarded by a per-topic blocking advisory lock (`pg_advisory_lock`). Concurrent callers wait for the lock holder to finish.
- NFR-05: The library is packaged as a standard JVM library. It has no runtime dependencies beyond PostgreSQL 17, JDBI 3, HikariCP, Flyway, the OTel Java SDK, Guava (Murmur3), and the Kotlin coroutines library.
- NFR-06: Integration tests run against a real Postgres 17 Alpine instance managed by Docker Compose. Testcontainers is not used.

---

## 8. Constraints

- PostgreSQL 17 (Alpine) is the only supported database.
- JDBI 3 is used for all SQL interactions except the consumer inner fetch loop, which uses raw JDBC for minimal overhead.
- Kotlin coroutines and Flows are used for async batching and background jobs.
- Flyway is used for metadata schema management only.
- OpenTelemetry Java SDK for metrics and tracing.
- SLF4J for logging.
- Topic names must match `[a-z0-9_]+`.

---

## 9. Success Criteria

- A producer can write messages to a topic and a consumer in a separate JVM process reads them in order with correct offset semantics.
- Consumer group rebalancing reassigns partitions correctly when members join and leave, including crash scenarios.
- Compaction correctly removes superseded records inline and tombstones via the retention job.
- The inflight watermark mechanism correctly prevents consumers from reading uncommitted records under concurrent producer load.
- Consumer lag is observable via the `lag()` API and as an OTel metric.
- Distributed traces connect a producer span to the corresponding consumer span via propagated headers.
- All integration tests pass against a Docker Compose Postgres 17 Alpine instance in a clean environment.

---

## 10. Out of Scope for This Document

Detailed API signatures, SQL schemas, Flyway migration file structure, class diagrams, sequence diagrams, and test architecture are covered in the HLD and LLD.
