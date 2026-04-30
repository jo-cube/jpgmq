# jpgmq — Product Requirements Document

**Version:** 1.0  
**Status:** Draft  
**Last Updated:** 2026-04-30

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
- Manage its own schema via Flyway, with the first application instance to start applying migrations.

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

---

## 5. Personas

**Application Developer** — embeds jpgmq as a library dependency. Writes producers and consumers in Kotlin. Wants a familiar Kafka-like API without standing up additional infrastructure.

**Platform / DevOps Engineer** — owns the Postgres instance. Needs visibility into consumer lag, partition assignments, and retention behaviour. Does not want to manage a separate message broker.

---

## 6. Functional Requirements

### 6.1 Topics

- FR-01: A topic is a named, ordered, partitioned log stored as a partitioned PostgreSQL table.
- FR-02: Topics must be created before use. Topic creation is idempotent and safe to call from multiple concurrent application instances.
- FR-03: Each topic has a configurable partition count (default: 4), a compaction flag, and an optional retention period in milliseconds.
- FR-04: Topic DDL (tables, sequences, indexes) is managed by Flyway. Application instances apply pending migrations on startup.
- FR-05: For compacted topics, a retention period applies specifically to tombstone records. For non-compacted topics, the retention period applies to all records.

### 6.2 Producers

- FR-06: A producer writes messages to a topic. Each message has an optional key (byte array), a value (byte array, null for tombstones), and optional headers (key-value string pairs).
- FR-07: Partition selection uses Murmur3 on the key. Null-key messages are assigned to a random partition.
- FR-08: Each partition has its own monotonically increasing offset sequence. Offsets are unique and ordered within a partition.
- FR-09: Producers support single-message and batch writes. Batch writes flush as a single transaction.
- FR-10: Producers support async batching via Kotlin coroutines: accumulate up to N messages or until T milliseconds elapse, then flush.
- FR-11: For compacted topics, producing a message with a given key atomically inserts the new record and deletes all prior records with the same key in the same partition within the same transaction.
- FR-12: Producing a null value constitutes a tombstone. Compaction deletion of prior records for that key still fires. The tombstone itself persists until the retention job removes it.
- FR-13: Producer failures (transaction rollback) surface as exceptions. Retry is the caller's responsibility. Burned sequence values (gaps in offsets) are acceptable and documented.
- FR-14: Producers register each in-flight offset in a watermark table before inserting the record and clear it on commit, within the same transaction.

### 6.3 Consumers

- FR-15: A consumer belongs to exactly one consumer group and subscribes to exactly one topic.
- FR-16: Multiple consumer instances may belong to the same group. Each partition is assigned to at most one consumer instance within a group at any time.
- FR-17: Consumers use a poll-based API. The caller drives the poll loop.
- FR-18: Each poll returns a batch of records up to a configurable maximum, read sequentially by offset from the consumer's last committed position.
- FR-19: Consumers never read past the safe watermark — the minimum unacknowledged in-flight producer offset for that partition.
- FR-20: Offset commits are manual. The caller explicitly commits after processing a batch. The committed offset is the end-offset of the batch.
- FR-21: On restart or crash recovery, the consumer resumes from the last committed offset (at-least-once delivery).
- FR-22: When a consumer group reads a topic for the first time, the starting offset is determined by a per-group configuration: `earliest` (read from offset 0) or `latest` (read only new records). Default is `latest`.

### 6.4 Consumer Groups and Rebalancing

- FR-23: Partition assignment uses a sticky round-robin strategy. On rebalance, existing assignments are preserved where possible; only freed partitions are redistributed.
- FR-24: When a consumer joins a group, assignment is delayed by a configurable window (`rebalance_delay_ms`, default 500ms) to allow other instances starting concurrently to join the same rebalance round. This prevents the first instance from claiming all partitions in a rolling deployment.
- FR-25: Partition exclusivity is enforced by PostgreSQL session-scoped advisory locks. A consumer holds an advisory lock for each assigned partition. If the connection drops, the lock is released automatically by Postgres.
- FR-26: Consumers write heartbeats to a membership table at a configurable interval. Stale heartbeats (beyond `session_timeout_ms`) signal that a member has left and trigger a rebalance attempt.
- FR-27: On graceful shutdown, a consumer deletes its membership record and releases its advisory locks, triggering an immediate rebalance without waiting for heartbeat timeout.
- FR-28: During a rebalance (member status = `joining`), affected consumers pause fetching until assignment is finalised.
- FR-29: Rebalance coordination is performed by whichever consumer wins a rebalance advisory lock. The rebalance epoch increments on each rebalance to detect and discard stale assignment results.

### 6.5 Compaction and Retention

- FR-30: Superseded records for compacted topics are deleted inline at produce time within the same transaction as the insert.
- FR-31: A background retention job runs per partition, elected via advisory lock so only one instance per partition runs it.
- FR-32: For non-compacted topics with a retention period set, the job deletes records older than `retention_ms`.
- FR-33: For compacted topics, the job deletes tombstone records older than `retention_ms`.
- FR-34: The retention job also cleans up abandoned in-flight watermark entries older than 30 seconds (producer crashed mid-transaction).

### 6.6 Observability

- FR-35: The library emits OpenTelemetry metrics via the OTel Java SDK. The OTel Java agent provides automatic JDBC instrumentation; the library adds domain-level metrics on top.
- FR-36: Required metrics: consumer lag per (group, topic, partition), produce latency (histogram), batch size (histogram), rebalance count (counter), poll latency (histogram).
- FR-37: The library exposes a `lag()` API that returns the current consumer lag per partition for a given group without requiring the caller to query Postgres directly.
- FR-38: Distributed traces span producer and consumer boundaries. The OTel trace context is serialised into the `headers` column of each message at produce time and restored at consume time, making the consumer span a child of the producer span.
- FR-39: All internal logging uses SLF4J.

---

## 7. Non-Functional Requirements

- NFR-01: The library must not start any threads or coroutines without the caller's awareness. A default internal `CoroutineScope` is provided but callers may supply their own.
- NFR-02: The caller provides a `DataSource`. The library manages its own HikariCP pool internally if needed, but the dedicated consumer connection (for advisory lock holding) is managed explicitly and not drawn from the shared pool transparently.
- NFR-03: All DDL is managed by Flyway. The library applies pending migrations on first use, guarded by an advisory lock to prevent races in multi-instance deployments.
- NFR-04: Topic creation uses `CREATE TABLE IF NOT EXISTS` and `CREATE SEQUENCE IF NOT EXISTS` throughout.
- NFR-05: The library is packaged as a standard JVM library. It has no runtime dependencies beyond PostgreSQL 17, JDBI 3, HikariCP, Flyway, the OTel Java SDK, and the Kotlin coroutines library.
- NFR-06: Integration tests run against a real Postgres 17 Alpine instance managed by Docker Compose. Testcontainers is not used.

---

## 8. Constraints

- PostgreSQL 17 (Alpine) is the only supported database.
- JDBI 3 is used for all SQL interactions except the consumer inner fetch loop, which uses raw JDBC for minimal overhead.
- Kotlin coroutines and Flows are used for async batching and background jobs.
- Flyway is used for schema management.
- OpenTelemetry Java SDK for metrics and tracing.
- SLF4J for logging.

---

## 9. Success Criteria

- A producer can write messages to a topic and a consumer in a separate JVM process reads them in order with correct offset semantics.
- Consumer group rebalancing reassigns partitions correctly when members join and leave, including crash scenarios.
- Compaction correctly removes superseded records inline and tombstones via the retention job.
- Consumer lag is observable via the `lag()` API and as an OTel metric.
- Distributed traces connect a producer span to the corresponding consumer span via propagated headers.
- All integration tests pass against a Docker Compose Postgres 17 Alpine instance in a clean environment.

---

## 10. Out of Scope for This Document

Detailed API signatures, SQL schemas, Flyway migration file structure, class diagrams, sequence diagrams, and test architecture are covered in the HLD and LLD.
