# Architecture

## Overview

jpgmq is an embedded Kotlin library — not a service. Multiple application instances coordinate through a shared PostgreSQL 18+ database using advisory locks, heartbeat rows, and atomic SQL operations. There is no broker.

```
┌─────────────────────────────────────────────────┐
│              Application JVM                      │
│  ┌──────────┐  ┌──────────┐  ┌────────────────┐ │
│  │ Producer │  │ Consumer │  │ RetentionJob   │ │
│  └────┬─────┘  └────┬─────┘  └───────┬────────┘ │
│       │              │                │          │
│  ┌────▼──────────────▼────────────────▼────────┐ │
│  │           ConnectionManager                  │ │
│  │  (HikariCP pool + raw pinned connections)    │ │
│  └──────────────────────┬───────────────────────┘ │
└─────────────────────────┼─────────────────────────┘
                          │ JDBC
                ┌─────────▼─────────┐
                │   PostgreSQL 18+  │
                │  pgmq_* metadata  │
                │  topic_* tables   │
                └───────────────────┘
```

## Table / Schema Ownership

| Owner | Tables | Created by |
|-------|--------|-----------|
| Flyway | `pgmq_topics`, `pgmq_consumer_groups`, `pgmq_group_members`, `pgmq_partition_assignments`, `pgmq_offsets`, `pgmq_inflight_offsets` | `V1__create_metadata_tables.sql` |
| TopicAdmin (dynamic) | `topic_{name}_p{n}` (partition tables), sequences, BRIN indexes, key indexes | `TopicAdmin.createTopic()` via `IF NOT EXISTS` DDL |

Flyway runs at `JpgmqClient.build()` time. Topic DDL is never Flyway-managed.

## Producer Write Path

1. **Partition selection**: Key present → Murmur3 hash mod partition count. No key → random partition.
2. **Allocate offset**: `nextval('topic_{name}_p{n}_offset_seq')` — called outside the transaction boundary (intentionally).
3. **Inflight marker INSERT** (auto-commit, immediately visible): row in `pgmq_inflight_offsets` with the allocated sequence value.
4. **Begin transaction.**
5. **INSERT record** into `topic_{name}_p{n}`.
6. **Inline compaction** (compacted topics only): DELETE prior records with same key within this transaction.
7. **DELETE inflight marker** — inside the same transaction, so it disappears atomically on commit.
8. **Commit.**

On rollback: the inflight marker remains (stale). It becomes eligible for GC after 30 seconds by the retention job.

## Inflight Watermark Pattern

Consumers must not read records that a producer has allocated but not yet committed. The watermark works as follows:

- `WatermarkTracker` queries `MIN("offset")` from `pgmq_inflight_offsets` for the partition.
- Consumer's `PartitionFetcher` reads only records with `offset <= MIN(inflight) - 1` or all committed records up to the sequence state if no inflight markers exist.
- When no inflight marker exists, `WatermarkTracker` accounts for PostgreSQL sequence `is_called`; unused partitions return `last_value - 1`.
- This guarantees consumers never observe a partially-committed write.
- Stale markers (from crashed producers) are cleaned up by `RetentionJob` after 30 seconds.

## Consumer Poll Path

1. **Heartbeat**: Consumer periodically updates `heartbeat_at` in `pgmq_group_members`.
2. **Check epoch**: Compare local `rebalance_epoch` against DB value. If different, re-fetch partition assignments.
3. **For each assigned partition**:
   - Query watermark (min inflight offset).
    - Fetch records from `topic_{name}_p{n}` where `offset > committed_offset AND offset <= watermark`.
   - Limit: `maxRecordsPerPartition` per poll.
4. **Extract trace context** from `_otel_` headers and create consumer spans.
5. **Return records** to application code.

Offset commits are explicit: `consumer.commit(partition, offset)` or `consumer.commitAll(map)`.

## Rebalance Model

- **Coordinator**: Whichever consumer is currently running a rebalance under the rebalance advisory lock.
- **Trigger**: New member joins, existing member times out (no heartbeat for `sessionTimeoutMs`), or member explicitly leaves.
- **Delay**: On join, the coordinator waits `rebalance_delay_ms` (default 500ms) to batch concurrent joiners.
- **Algorithm**: Sticky round-robin (`StickyRoundRobin`) — preserves existing assignments where possible.
- **Epoch**: Each rebalance increments `rebalance_epoch` in `pgmq_consumer_groups`. Non-coordinator members detect changes by comparing their local epoch during heartbeat.
- **Stale member eviction**: Members whose `heartbeat_at` exceeds `sessionTimeoutMs` are removed (DELETE never self-evicts).

## Retention Model

- **Election**: Consumer assigned to a partition starts a `RetentionJob` using class-4 advisory lock (non-blocking try).
- **Non-compacted topics**: DELETE records older than `retention_ms`.
- **Compacted topics**: Only tombstones (null value) older than `retention_ms` are deleted. Superseded records are already removed inline by the producer.
- Compaction is allowed to remove older versions before every consumer group has read them. This matches Kafka compacted-topic semantics: consumers see the retained log, not every historical value.
- **Inflight GC**: Unconditionally deletes inflight markers older than 30 seconds (covers producer crashes).
- **Interval**: Configurable via `retentionIntervalMs` (default 60s).

## Connection Model

| Purpose | Pool | Lifecycle |
|---------|------|-----------|
| General queries (produce, admin, metadata) | HikariCP | Returned after each operation |
| Consumer partition locks | Raw DataSource (unpooled) | Pinned for consumer lifetime |
| Retention job locks | Raw DataSource (unpooled) | Own pinned connection tied to partition ownership |

Consumers acquire connections directly from the raw `DataSource` to hold session-scoped `pg_advisory_lock`. Returning these to HikariCP would release the lock.
Retention jobs also use raw pinned connections so retention SQL does not share or close the consumer fetch connection.

## Tracing and Metrics

- **Library**: OpenTelemetry API (optional, no-op default).
- **Producer spans**: `jpgmq.produce` (PRODUCER kind), attributes: `jpgmq.topic`.
- **Consumer spans**: `jpgmq.consume` (CONSUMER kind), linked to producer span via context propagation.
- **Context propagation**: Stored in `headers` JSONB column with `_otel_` prefix keys. Codec: `HeaderCodec`.
- **Metrics**: producer latency, batch size, consumer lag histogram, poll latency, rebalance count.
- User-provided header keys starting with `_otel_` are rejected at `ProducerRecord` construction.

## Advisory Lock Key Space

| Class | Purpose |
|-------|---------|
| 1 | Topic creation serialization (blocking) |
| 2 | Partition assignment locks (consumer ownership) |
| 3 | Rebalance serialization |
| 4 | Retention job election per partition (non-blocking try) |

All lock IDs are stable 64-bit values derived from the lock class and a SHA-256 hash of the logical resource.
