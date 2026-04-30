# jpgmq — High Level Design

**Version:** 1.0  
**Status:** Draft  
**Last Updated:** 2026-04-30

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
│                             │  JDBC / JDBI                       │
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

Each topic is a single declaratively partitioned table, partitioned by `LIST (partition_num)`. Each list partition is a concrete heap table with its own sequence.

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

CREATE SEQUENCE topic_{name}_p{n}_offset_seq
    OWNED BY topic_{name}_p{n}.offset;

CREATE INDEX ON topic_{name}_p{n} USING BRIN (offset);

-- Compacted topics only:
CREATE INDEX ON topic_{name}_p{n} (key);
```

Notes:
- `value IS NULL` denotes a tombstone.
- `headers` stores arbitrary caller metadata plus the serialised OTel trace context under a reserved key (`_otel_ctx`).
- The BRIN index on `offset` is effective because offsets are monotonically increasing and match physical insert order. It allows the planner to skip large blocks of old data when reading near the tail.
- The `key` index on compacted partitions supports the inline compaction delete (`DELETE WHERE key = :k AND offset < :new_offset`).

### 2.2 Metadata Tables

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

Responsible for all DDL operations. Called by both producers and consumers on first use of a topic. Protected by a Postgres advisory lock keyed on the topic name hash to prevent concurrent DDL races in multi-instance deployments.

Responsibilities:
- Create the parent partitioned table and all partition tables/sequences/indexes.
- Register the topic in `pgmq_topics`.
- Create consumer group rows and initial `pgmq_offsets` rows on group registration.
- All DDL uses `IF NOT EXISTS` — safe to call repeatedly.

### 3.2 ConnectionManager

Manages two categories of connections:

**Pooled connections (HikariCP):** Used for producer writes, metadata reads/writes, admin operations. Drawn from the pool, returned after each operation.

**Pinned connections:** Used by each consumer instance for the lifetime of its partition advisory locks. These are acquired from the pool once and held — they must not be returned until the consumer shuts down or rebalances. The advisory lock is session-scoped; returning the connection to the pool would release the lock.

### 3.3 Producer

Stateless except for its async batch buffer. The core write path is:

1. Compute partition via Murmur3(key) mod partition_count (or random for null key).
2. Call `nextval(topic_{name}_p{n}_offset_seq)` — non-transactional, cheap.
3. Within a single transaction:
    - INSERT into `pgmq_inflight_offsets`.
    - INSERT into `topic_{name}` (routed to correct partition by Postgres).
    - For compacted topics: DELETE from `topic_{name}` WHERE partition_num = :p AND key = :k AND offset < :new_offset.
    - DELETE from `pgmq_inflight_offsets`.
4. Emit OTel span and produce latency metric.

Batch mode accumulates messages in a channel and flushes as a single transaction when count or time threshold is reached.

### 3.4 WatermarkTracker

A read-only component used by consumers to compute the safe read watermark for a partition:

```sql
SELECT COALESCE(MIN(offset) - 1,
    (SELECT last_value FROM topic_{name}_p{n}_offset_seq))
FROM pgmq_inflight_offsets
WHERE topic_name = :t AND partition_num = :p
```

If no in-flight offsets exist, the watermark is the current sequence `last_value` — everything committed is safe to read. If any offsets are in-flight, consumers read only up to one below the minimum in-flight offset.

### 3.5 Consumer

Each consumer instance is scoped to one topic and one consumer group. It manages:

- **Rebalancer** — coordinates join, assignment, heartbeat, and graceful leave.
- **PartitionFetcher** — one per assigned partition; holds a pinned connection; runs the poll loop.
- **OffsetStore** — reads and writes committed offsets to `pgmq_offsets`.

The poll loop per partition:
```
1. Check rebalance status — pause if status = 'joining'
2. Read watermark from WatermarkTracker
3. SELECT ... FROM topic_{name} 
       WHERE partition_num = :p 
         AND offset > :committed_offset 
         AND offset <= :watermark
       ORDER BY offset
       LIMIT :batch_size
4. Return batch to caller
5. Caller processes batch
6. Caller calls commit(endOffset) → UPDATE pgmq_offsets
7. Emit consumer lag metric
```

### 3.6 RebalanceCoordinator

Handles the full rebalance lifecycle for a consumer group.

**Join flow:**
```
1. INSERT into pgmq_group_members (status='joining')
2. Wait rebalance_delay_ms
3. pg_try_advisory_lock(rebalance_lock_id) — spin until acquired
4. Read all 'stable' + 'joining' members
5. Read current pgmq_partition_assignments
6. Sticky round-robin: keep existing (member → partition) pairs where member 
   still present; distribute freed/new partitions round-robin
7. Write new assignments to pgmq_partition_assignments (increment epoch)
8. Update all affected members to status='stable'
9. Release rebalance advisory lock
10. Each member applies its assignment: acquire partition advisory locks,
    begin fetching
```

**Heartbeat loop:** Runs in a background coroutine. Updates `heartbeat_at` every `heartbeat_interval_ms`. Scans for members with stale `heartbeat_at` (> `session_timeout_ms` old) and triggers a rebalance if any are found.

**Graceful leave:**
```
1. UPDATE pgmq_group_members SET status='leaving'
2. Release partition advisory locks
3. DELETE FROM pgmq_group_members
4. Trigger immediate rebalance (skip delay)
```

**Crash detection:** Advisory locks are released automatically by Postgres on connection drop. Other members detect the orphaned partitions via stale heartbeat and trigger rebalance.

### 3.7 RetentionJob

Runs as a background coroutine per partition, one active instance elected via advisory lock.

For non-compacted topics with retention set:
```sql
DELETE FROM topic_{name}_p{n}
WHERE produced_at < now() - (:retention_ms || ' milliseconds')::interval
```

For compacted topics:
```sql
DELETE FROM topic_{name}_p{n}
WHERE value IS NULL
  AND produced_at < now() - (:retention_ms || ' milliseconds')::interval
```

Also cleans up abandoned in-flight entries:
```sql
DELETE FROM pgmq_inflight_offsets
WHERE topic_name = :t
  AND partition_num = :n
  AND acquired_at < now() - interval '30 seconds'
```

---

## 4. Advisory Lock Key Space

Advisory locks take a 64-bit integer key (or two 32-bit integers). jpgmq uses the two-argument form `pg_try_advisory_lock(class, id)` to namespace lock types:

| Class | Purpose | ID derivation |
|---|---|---|
| 1 | Topic DDL lock | `hashCode(topic_name)` |
| 2 | Partition consumer lock | `(topic_hash << 16) \| partition_num` |
| 3 | Rebalance coordinator lock | `hashCode(group_id + topic_name)` |
| 4 | Retention job lock | `(topic_hash << 16) \| partition_num` |

Class values are constants defined in the library. This avoids collisions between different lock types that happen to share the same ID.

---

## 5. Distributed Tracing

OTel trace context is propagated through message headers using the W3C Trace Context format (`traceparent`, `tracestate`). These are stored under reserved header keys `_otel_traceparent` and `_otel_tracestate` in the `headers` JSONB column.

**Producer side:**
- A producer span is created for each produce operation (or batch).
- The current span context is injected into the message headers via the OTel `TextMapPropagator`.
- Span attributes follow OTel semantic conventions for messaging: `messaging.system = "jpgmq"`, `messaging.destination = topic_name`, `messaging.destination_kind = "topic"`, `messaging.kafka.partition = partition_num`.

**Consumer side:**
- On poll, the stored headers are read and the trace context is extracted.
- A consumer span is created as a child of the extracted context.
- This links the consumer processing span back to the original producer span in the trace visualiser (Jaeger, Tempo, etc.).

The OTel Java agent instruments HikariCP and JDBC automatically, so SQL queries within producer/consumer spans appear as child spans without any library code.

---

## 6. Schema Management

Flyway manages all DDL. The migration classpath is `db/migration/` within the library JAR.

**Static migrations** (present in the JAR, run once, never change):
- `V1__create_metadata_tables.sql` — all `pgmq_*` tables.

**Dynamic migrations** (generated at runtime, applied on topic/group creation):
- Topic table DDL is executed directly via JDBI in `TopicAdmin`, not as Flyway migrations. This is because the number of topics and partitions is not known at build time.
- Topic creation is idempotent (`IF NOT EXISTS`) and guarded by a DDL advisory lock.

Flyway is configured with `baselineOnMigrate = true` and `outOfOrder = false`. The first application instance to start applies pending migrations; subsequent instances skip them (Flyway's default lock-based behaviour handles this).

---

## 7. Multi-Instance Deployment Behaviour

```
Pod A starts → acquires Flyway schema lock → applies V1 migration → releases lock
Pod B starts → tries Flyway lock → waits → lock released → sees V1 already applied → proceeds
Pod C starts → same as B

Pod A registers consumer → joins group → waits rebalance_delay_ms
Pod B registers consumer → joins group → within delay window → same rebalance round
Pod C registers consumer → joins group → within delay window → same rebalance round
→ Single rebalance round assigns partitions across A, B, C evenly

Pod B crashes → advisory locks released → A and C detect stale heartbeat
→ Rebalance: A or C wins coordinator lock → reassigns B's partitions
```

---

## 8. Technology Stack

| Concern | Choice |
|---|---|
| Language | Kotlin |
| SQL access (general) | JDBI 3 |
| SQL access (hot fetch path) | Raw JDBC |
| Connection pooling | HikariCP |
| Schema management | Flyway |
| Async / concurrency | Kotlin Coroutines + Flow |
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
