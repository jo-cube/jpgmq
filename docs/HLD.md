# jpgmq — High Level Design

**Version:** 1.1  
**Status:** Draft  
**Last Updated:** 2026-05-01

---

## 1. System Overview

jpgmq is an embedded Kotlin library. There is no broker process. Every application that depends on jpgmq connects directly to the shared PostgreSQL 17 database. Producers, consumers, and background jobs are all library components running inside the caller's JVM.

```
┌─────────────────────────────────────────────────────────────────┐
│                        Application JVM                          │
│                                                                 │
│  ┌─────────────┐   ┌──────────────┐   ┌─────────────────────┐  │
│  │  Producer   │   │   Consumer   │   │  Background Jobs    │  │
│  │             │   │              │   │  (retention,        │  │
│  │  batch      │   │  poll loop   │   │   watermark GC,     │  │
│  │  coroutine  │   │  rebalancer  │   │   heartbeat)        │  │
│  └──────┬──────┘   └──────┬───────┘   └──────────┬──────────┘  │
│         │                 │                       │             │
│  ┌──────▼─────────────────▼───────────────────────▼──────────┐  │
│  │                    jpgmq Core                              │  │
│  │   TopicAdmin │ ConnectionManager │ WatermarkTracker        │  │
│  │   RebalanceCoordinator │ OffsetStore │ OTel Instrumentation│  │
│  └──────────────────────────┬─────────────────────────────────┘  │
│                             │  JDBC                              │
└─────────────────────────────┼───────────────────────────────────┘
                              │
                    ┌─────────▼──────────┐
                    │   PostgreSQL 17     │
                    │                    │
                    │  topic tables      │
                    │  metadata tables   │
                    │  sequences         │
                    │  advisory locks    │
                    └────────────────────┘
```

Multiple application instances (e.g. in a Kubernetes deployment) each embed jpgmq and connect to the same Postgres instance. Coordination between instances happens entirely through the database — advisory locks, heartbeat rows, and partition assignment rows.

---

## 2. PostgreSQL Schema

### 2.1 Topic Tables

Each topic is a single declaratively partitioned table, partitioned by `LIST (partition_num)`. Each list partition is a concrete heap table with its own offset sequence.

```
topic_{name}                         ← parent partitioned table
  topic_{name}_p0                    ← partition 0 heap
  topic_{name}_p1                    ← partition 1 heap
  ...
  topic_{name}_pN                    ← partition N heap

topic_{name}_p0_offset_seq           ← sequence owned by p0
topic_{name}_p1_offset_seq           ← sequence owned by p1
...
```

**Parent table definition:**
```sql
CREATE TABLE topic_{name} (
    partition_num   SMALLINT    NOT NULL,
    offset          BIGINT      NOT NULL,
    key             BYTEA,
    value           BYTEA,
    headers         JSONB,
    produced_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (partition_num, offset)
) PARTITION BY LIST (partition_num);
```

**Per-partition:**
```sql
CREATE TABLE topic_{name}_p{n}
    PARTITION OF topic_{name} FOR VALUES IN ({n});

CREATE SEQUENCE topic_{name}_p{n}_offset_seq;

CREATE INDEX ON topic_{name}_p{n} USING BRIN (offset);

-- Compacted topics only:
CREATE INDEX ON topic_{name}_p{n} (key);
```

Notes:
- `value IS NULL` denotes a tombstone.
- `headers` stores arbitrary caller metadata plus the serialised OTel trace context under reserved keys with the `_otel_` prefix (specifically `_otel_traceparent` and `_otel_tracestate` per W3C Trace Context format).
- The BRIN index on `offset` is effective because offsets are monotonically increasing and match physical insert order. It allows the planner to skip large blocks of old data when reading near the tail.
- The `key` index on compacted partitions supports the inline compaction delete (`DELETE WHERE key = :k AND offset < :new_offset`).

### 2.2 Metadata Tables (Flyway-managed)

These tables are created by Flyway migrations `V1__create_metadata_tables.sql` and `V2__add_rebalance_epoch.sql` and are the only tables managed by Flyway. Topic tables are managed dynamically by `TopicAdmin`.

```sql
-- Topic registry
CREATE TABLE pgmq_topics (
    topic_name        TEXT      PRIMARY KEY,
    partition_count   SMALLINT  NOT NULL DEFAULT 4,
    compacted         BOOL      NOT NULL DEFAULT false,
    retention_ms      BIGINT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Consumer group registry
CREATE TABLE pgmq_consumer_groups (
    group_id            TEXT    PRIMARY KEY,
    topic_name          TEXT    NOT NULL REFERENCES pgmq_topics(topic_name),
    initial_offset      TEXT    NOT NULL DEFAULT 'latest',  -- 'earliest' | 'latest'
    rebalance_delay_ms  INT     NOT NULL DEFAULT 500,
    rebalance_epoch     INT     NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Active group members
CREATE TABLE pgmq_group_members (
    group_id         TEXT        NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    member_id        TEXT        NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'joining',  -- joining | stable | leaving
    rebalance_epoch  INT         NOT NULL DEFAULT 0,
    heartbeat_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    joined_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, member_id)
);

-- Current partition assignment
CREATE TABLE pgmq_partition_assignments (
    group_id      TEXT     NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    topic_name    TEXT     NOT NULL,
    partition_num SMALLINT NOT NULL,
    member_id     TEXT     NOT NULL,
    epoch         INT      NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id, topic_name, partition_num)
);

-- Committed consumer offsets
CREATE TABLE pgmq_offsets (
    group_id         TEXT     NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    topic_name       TEXT     NOT NULL,
    partition_num    SMALLINT NOT NULL,
    committed_offset BIGINT   NOT NULL DEFAULT -1,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, topic_name, partition_num)
);

-- Producer in-flight offset watermark
CREATE TABLE pgmq_inflight_offsets (
    topic_name    TEXT        NOT NULL,
    partition_num SMALLINT    NOT NULL,
    offset        BIGINT      NOT NULL,
    producer_id   TEXT        NOT NULL,
    acquired_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic_name, partition_num, offset)
);
```

---

## 3. Component Architecture

### 3.1 TopicAdmin

Responsible for all topic DDL operations. Called explicitly by the application via `JpgmqClient.createTopic()`. Producers and consumers do NOT auto-create topics — they validate that a topic exists and throw an error if it does not.

**Responsibilities:**
- Create the parent partitioned table and all partition tables/sequences/indexes.
- Register the topic in `pgmq_topics`.
- Create consumer group rows and initial `pgmq_offsets` rows on group registration.
- All DDL uses `IF NOT EXISTS` — safe to call repeatedly (idempotent).
- DDL operations are protected by a per-topic blocking advisory lock (`pg_advisory_lock`) so concurrent callers wait rather than fail. After the lock is acquired, all DDL is `IF NOT EXISTS`, making the second caller's work a no-op.
- If a topic already exists, the existing configuration is preserved regardless of the parameters passed in a subsequent call (first `createTopic()` wins).

**Consumer group creation:**
- Inserts a row into `pgmq_consumer_groups`.
- Initializes `pgmq_offsets` rows for all partitions of the topic.
- For `initial_offset = 'latest'`: queries each partition's offset sequence, reading both `last_value` and `is_called`. If the sequence has been used (`is_called = true`), sets `committed_offset` to `last_value` (so consumers only see records produced after group creation). If the sequence has never been used (`is_called = false`, meaning the partition is empty), sets `committed_offset` to `last_value - 1` so the first record ever produced will be visible.
- For `initial_offset = 'earliest'`: sets `committed_offset` to -1 (so consumers start from the beginning).
- Requires the topic to already exist.

### 3.2 ConnectionManager

Manages two categories of connections:

**Internal HikariCP pool:** The library creates its own HikariCP pool from the caller-provided `DataSource` or connection parameters. Used for producer writes, metadata reads/writes, admin operations, and inflight watermark registration. Connections are drawn from the pool and returned after each operation.

**Pinned connections:** Used by each consumer instance for the lifetime of its partition advisory locks. These are acquired from the underlying DataSource directly (bypassing HikariCP) and held — they must not be returned until the consumer shuts down or rebalances. The advisory lock is session-scoped; returning the connection would release the lock.

**Invariants:**
- Pinned connections are never mixed with pooled connections.
- A pinned connection is released only on graceful leave, rebalance revocation, or connection failure.
- The pool is configured with appropriate limits to avoid exhausting Postgres `max_connections`.

### 3.3 Producer

Stateless except for its async batch buffer. The core write path for a single record is:

1. Validate topic exists in `pgmq_topics` (cached after first lookup).
2. Compute partition via `Murmur3(key) mod partition_count` (or `ThreadLocalRandom` for null key).
3. Call `nextval(topic_{name}_p{n}_offset_seq)` — non-transactional, immediately committed.
4. **Register inflight:** INSERT into `pgmq_inflight_offsets` with auto-commit ON using the already allocated offset — this makes the inflight marker immediately visible to all concurrent sessions.
5. **Begin main transaction** (autoCommit = false):
   - INSERT record into `topic_{name}`.
   - For compacted topics: DELETE superseded records (`WHERE key = :k AND offset < :new_offset`).
   - DELETE from `pgmq_inflight_offsets` (clears the marker as part of this transaction).
   - COMMIT — record insertion and inflight marker removal become visible atomically.
6. On rollback: the inflight marker remains visible (it was auto-committed in step 4). The retention GC job removes stale inflight entries older than 30 seconds on its next cycle (see §3.7 for timing).
7. Emit OTel span and produce latency metric.

**Batch write path:**
- Steps 2–3 are performed for each record, grouped by partition.
- Step 4 registers one inflight entry per partition, using the minimum offset for that partition in the batch.
- Step 5 inserts all records and performs compaction deletes in a single transaction, then deletes all inflight entries.
- The entire batch commits or rolls back atomically.

### 3.4 WatermarkTracker

A read-only component used by consumers to compute the safe read watermark for a partition:

```sql
SELECT COALESCE(MIN(offset) - 1,
    (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END
     FROM topic_{name}_p{n}_offset_seq))
FROM pgmq_inflight_offsets
WHERE topic_name = :t AND partition_num = :p
```

**Semantics:**
- If no in-flight offsets exist, the watermark equals the sequence's latest safe value, accounting for PostgreSQL `is_called` (`last_value - 1` for unused sequences, otherwise `last_value`).
- If any offsets are in-flight, consumers read only up to one below the minimum in-flight offset.
- For a newly created partition with no records produced: `last_value = 1` and `is_called = false`. The watermark query returns `last_value - 1` (0), so `latest` groups start after offset 0 and `earliest` groups still return no rows until the first record exists.

### 3.5 Consumer

Each consumer instance is scoped to one topic and one consumer group. On construction, it validates that both the topic and consumer group exist (throws if not).

**Managed sub-components:**
- **RebalanceCoordinator** — coordinates join, assignment, heartbeat, and graceful leave.
- **PartitionFetcher** — one per assigned partition; holds a pinned connection; executes the fetch query.
- **OffsetStore** — reads and writes committed offsets to `pgmq_offsets`.
- **RetentionJob** — one per assigned partition; elected via advisory lock; runs in background.

**The poll loop per partition:**
```
1. Check rebalance status — return empty if local status = 'joining'
2. Read watermark from WatermarkTracker
3. SELECT ... FROM topic_{name}
       WHERE partition_num = :p
         AND offset > :committed_offset
         AND offset <= :watermark
       ORDER BY offset
       LIMIT :max_records_per_partition
4. Return batch to caller
5. Caller processes batch
6. Caller calls commit(partitionNum, endOffset) → UPDATE pgmq_offsets
7. Emit consumer lag metric
```

**Offset commit contract:** The `commit()` call updates `pgmq_offsets` with a monotonicity guard (`committed_offset <= new_offset`). Committing an offset less than or equal to the current committed offset is a silent no-op — no error is raised.

**Poll timeout:** If no records are available from any assigned partition, the poll suspends for up to `pollTimeoutMs` (consumer-level configuration, default 1000ms) before returning an empty list.

### 3.6 RebalanceCoordinator

Handles the full rebalance lifecycle for a consumer group.

**Join flow:**
```
1. INSERT into pgmq_group_members (status='joining')
2. Wait rebalance_delay_ms
3. pg_advisory_lock(rebalance_lock_class, rebalance_lock_id) — blocks until acquired
4. Read all 'stable' + 'joining' members
5. Read current pgmq_partition_assignments
6. Sticky round-robin: keep existing (member → partition) pairs where member
   still present; distribute freed/new partitions round-robin
7. Write new assignments to pgmq_partition_assignments (increment epoch)
8. Increment the group rebalance_epoch and set all members status='stable'
9. Release rebalance advisory lock
10. Each member applies its assignment: acquire partition advisory locks,
    start PartitionFetcher and RetentionJob per assigned partition
```

**Epoch-based rebalance detection (non-coordinator members):**
Each member's heartbeat loop compares the member's local `rebalance_epoch` with the epoch stored in `pgmq_consumer_groups`. If the DB epoch is greater than the local epoch:
1. The member pauses fetching (local status = 'joining').
2. Re-reads its assignments from `pgmq_partition_assignments`.
3. Releases advisory locks for partitions it no longer owns.
4. Acquires advisory locks for newly assigned partitions.
5. Starts/stops PartitionFetcher and RetentionJob instances accordingly.
6. Updates local epoch and resumes fetching (local status = 'stable').

This mechanism ensures that ALL group members — not just the rebalance coordinator — eventually converge on the new assignment. Convergence time is bounded by one heartbeat interval.

**Heartbeat loop:** Runs in a background coroutine within the library's `CoroutineScope`. Updates `heartbeat_at` every `heartbeat_interval_ms`. Additionally:
1. Checks for epoch changes: if `rebalance_epoch` in DB > local epoch, triggers re-application of assignments (see epoch-based detection above).
2. Scans for members with stale `heartbeat_at` (> `session_timeout_ms` old). If stale members are found:
   a. DELETE the stale member rows (excluding the current member — stale detection never self-evicts).
   b. Acquire rebalance lock and trigger rebalance.
   c. Multiple heartbeat loops may detect the same stale member concurrently — the rebalance lock serializes them.

**Graceful leave:**
```
1. UPDATE pgmq_group_members SET status='leaving'
2. Release partition advisory locks (stops PartitionFetcher and RetentionJob)
3. DELETE FROM pgmq_group_members
4. Trigger immediate rebalance (skip delay)
```

**Crash detection:** Advisory locks are released automatically by Postgres on connection drop. Other members detect the orphaned partitions via stale heartbeat and trigger rebalance.

### 3.7 RetentionJob

Runs as a background coroutine per partition. Started by the consumer that is assigned that partition. Elected via advisory lock so only one instance per partition runs the job at any time.

**Lifecycle:**
- Started when a consumer is assigned a partition (after acquiring partition advisory lock).
- Stopped when the consumer loses the partition (rebalance revocation or shutdown).
- If the retention advisory lock cannot be acquired (another instance holds it from a prior assignment that hasn't fully released), the job is a no-op for this instance.

**For non-compacted topics with retention set:**
```sql
DELETE FROM topic_{name}_p{n}
WHERE produced_at < now() - (:retention_ms || ' milliseconds')::interval
```

**For compacted topics:**
```sql
DELETE FROM topic_{name}_p{n}
WHERE value IS NULL
  AND produced_at < now() - (:retention_ms || ' milliseconds')::interval
```

**Inflight GC (always runs regardless of retention_ms):**
```sql
DELETE FROM pgmq_inflight_offsets
WHERE topic_name = :t
  AND partition_num = :n
  AND acquired_at < now() - interval '30 seconds'
```

**Run interval:** Configurable, default 60 seconds. Because the GC eligibility threshold is 30 seconds and the job runs every 60 seconds, the worst-case latency from marker creation to removal is approximately `30s + 60s = 90s` with default settings. The first retention pass runs after one full interval elapses, not immediately on job start.

---

## 4. Advisory Lock Key Space

Advisory locks use the two-argument form `pg_advisory_lock(class, id)` or `pg_try_advisory_lock(class, id)` to namespace lock types:

| Class | Purpose | Lock type | ID derivation |
|---|---|---|---|
| 1 | Topic DDL lock | Blocking (`pg_advisory_lock`) | `hashCode(topic_name)` |
| 2 | Partition consumer lock | Try (`pg_try_advisory_lock`) | `hashCode(group_id + ':' + topic_name + ':' + partition_num)` |
| 3 | Rebalance coordinator lock | Blocking (`pg_advisory_lock`) | `hashCode(group_id + topic_name)` |
| 4 | Retention job lock | Try (`pg_try_advisory_lock`) | `hashCode('retention:' + topic_name + ':' + partition_num)` |

Class values are constants defined in the library. This prevents collisions between different lock types that share the same ID derivation (e.g., classes 2 and 4 use the same ID formula but different class values).

**Lock type rationale:**
- **Blocking** (classes 1, 3): Callers should wait and succeed, not fail. Topic creation and rebalance are infrequent operations where waiting is acceptable and simplifies retry logic.
- **Try** (classes 2, 4): Callers need to know immediately whether the lock is available. A consumer must know if it successfully acquired a partition; a retention job should silently exit if another instance holds the lock.

---

## 5. Distributed Tracing

OTel trace context is propagated through message headers using the W3C Trace Context format. These are stored under reserved header keys `_otel_traceparent` and `_otel_tracestate` in the `headers` JSONB column.

**Producer side:**
- A producer span is created for each produce operation (or batch).
- The current span context is injected into the message headers via the OTel `TextMapPropagator`.
- Header keys are prefixed with `_otel_` to avoid collision with caller-supplied headers.
- Span attributes follow OTel semantic conventions for messaging: `messaging.system = "jpgmq"`, `messaging.destination = topic_name`, `messaging.destination_kind = "topic"`, `messaging.kafka.partition = partition_num`.

**Consumer side:**
- On poll, the stored headers are read and the trace context is extracted (stripping the `_otel_` prefix before passing to the propagator).
- A consumer span is created as a child of the extracted context.
- This links the consumer processing span back to the original producer span in the trace visualiser (Jaeger, Tempo, etc.).
- OTel-prefixed headers are stripped from the `ConsumerRecord.headers` map returned to the caller.

The OTel Java agent instruments HikariCP and JDBC automatically, so SQL queries within producer/consumer spans appear as child spans without any library code.

---

## 6. Schema Management

### What Flyway manages:
- All `pgmq_*` metadata tables (topic registry, consumer groups, members, assignments, offsets, inflight offsets).
- Migration classpath: `db/migration/` within the library JAR.
- Static migrations: `V1__create_metadata_tables.sql`, `V2__add_rebalance_epoch.sql`.
- Flyway is configured with `baselineOnMigrate = true` and `outOfOrder = false`.
- Applied on `JpgmqClient.Builder.build()`. The first instance to start acquires the Flyway schema lock and applies pending migrations; subsequent instances skip them.

### What Flyway does NOT manage:
- Topic tables, partition tables, sequences, and indexes.
- These are created dynamically by `TopicAdmin` because the number of topics and partition counts is not known at build time.
- Topic DDL uses `IF NOT EXISTS` throughout and is guarded by a per-topic blocking advisory lock.

---

## 7. Multi-Instance Deployment Behaviour

```
Pod A starts → JpgmqClient.build() → acquires Flyway schema lock → applies V1 → releases lock
Pod B starts → JpgmqClient.build() → Flyway lock → waits → sees V1 applied → proceeds
Pod C starts → same as B

App calls createTopic("orders", partitions=6) → any pod, idempotent via advisory lock

Pod A registers consumer → joins group → waits rebalance_delay_ms
Pod B registers consumer → joins group → within delay window → same rebalance round
Pod C registers consumer → joins group → within delay window → same rebalance round
→ Single rebalance round assigns partitions across A, B, C evenly (2 each)

Pod B crashes → advisory locks released → A and C detect stale heartbeat
→ Rebalance: A or C wins coordinator lock → reassigns B's partitions
→ Retention jobs for B's former partitions are started by A and C
```

---

## 8. Technology Stack

| Concern | Choice |
|---|---|
| Language | Kotlin |
| SQL access | Raw JDBC |
| Connection pooling | HikariCP (library-managed) |
| Schema management (metadata) | Flyway |
| Schema management (topics) | TopicAdmin (dynamic DDL) |
| Async / concurrency | Kotlin Coroutines + Flow |
| Hashing | Guava Murmur3 |
| Metrics + tracing | OpenTelemetry Java SDK |
| Logging | SLF4J |
| Database | PostgreSQL 17 Alpine |
| Integration tests | Docker Compose + Postgres 17 Alpine |

---

## 9. Constraints and Known Limitations

- **Offset gaps:** Because `nextval` is non-transactional, a rolled-back producer transaction leaves a gap in the offset sequence. Consumers treat offsets as sparse. The watermark mechanism ensures consumers never read past uncommitted data.
- **Single primary only:** jpgmq assumes a single writable Postgres primary. Standby reads are not used.
- **Partition count is fixed at topic creation:** Changing partition count requires a new topic and a migration strategy — out of scope for v1.
- **At-least-once delivery:** Consumers may re-process records after a crash. Idempotent consumer logic is the caller's responsibility.
- **Poison pills:** No dead-letter or retry mechanism in v1. The caller's processing function is responsible for handling errors.
- **Stale inflight window:** After a producer rollback, the orphaned inflight marker blocks consumer reads for that partition until the retention job's inflight GC removes it. Entries older than 30 seconds are eligible, but actual removal depends on the retention job interval (default 60s). Worst case: approximately 90 seconds with default settings. This is a deliberate safety trade-off.
- **Explicit creation required:** Both topics and consumer groups must be created before use. There is no auto-creation.
