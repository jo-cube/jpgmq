# Data Model: Producer Write Path & Safe-Read Watermark

**Feature**: 002-producer-watermark  
**Date**: 2026-05-01

## Entities

### ProducerRecord

The input message to be written to a topic.

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| key | `ByteArray?` | nullable | Partition routing key. Non-null: deterministic Murmur3 hash routing. Null: random partition |
| value | `ByteArray?` | nullable | Message payload. Null = tombstone (triggers compaction delete of same-key records) |
| headers | `Map<String, String>` | keys must NOT start with `_otel_` | User-defined metadata. Reserved prefix enforced at construction |

**Validation Rules**:
- `headers.keys.none { it.startsWith("_otel_") }` — enforced in `init` block, throws `IllegalArgumentException`

**State Transitions**: None (immutable data class)

---

### RecordAddress

The location where a record was durably stored.

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| partitionNum | `Int` | 0..(partitionCount-1) | Zero-based partition index |
| offset | `Long` | > 0 | Monotonically increasing offset within the partition (gaps possible from rollbacks) |

**State Transitions**: None (immutable data class, returned from produce operations)

---

### TopicConfig (cached per producer)

Resolved metadata about a topic, cached after first lookup.

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| topicName | `String` | matches `[a-z0-9_]+` | Validated topic identifier |
| partitionCount | `Int` | 1..256 | Number of partitions |
| compacted | `Boolean` | — | Whether inline compaction is active |
| retentionMs | `Long?` | nullable | Retention period (null = infinite) |

**Source**: `pgmq_topics` table (Phase 1 schema).  
**Cache semantics**: Immutable for producer lifetime. No invalidation, no TTL (FR-011).

---

### Inflight Offset Entry

A marker row in `pgmq_inflight_offsets` that blocks consumer reads past that offset.

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| topic_name | `TEXT` | NOT NULL | Topic this inflight belongs to |
| partition_num | `SMALLINT` | NOT NULL | Partition within the topic |
| offset | `BIGINT` | NOT NULL | The offset being written (not yet committed) |
| producer_id | `TEXT` | NOT NULL | UUID of the producing instance |
| acquired_at | `TIMESTAMPTZ` | NOT NULL DEFAULT now() | When the inflight marker was registered |

**Primary Key**: `(topic_name, partition_num, offset)`  
**Index**: `(topic_name, partition_num, acquired_at)` — for retention GC scans

**Lifecycle**:
1. INSERT with auto-commit (immediately visible to all sessions)
2. DELETE inside the main produce transaction (disappears atomically on commit)
3. On rollback: persists until retention GC removes entries > 30 seconds old

---

### Topic Partition Record (existing schema from Phase 1)

The actual message row stored in `topic_{name}_p{N}` tables.

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| partition_num | `SMALLINT` | NOT NULL | Partition (redundant with table but needed for partition routing) |
| offset | `BIGINT` | NOT NULL, UNIQUE per partition | Sequence-assigned monotonic offset |
| key | `BYTEA` | nullable | Message key |
| value | `BYTEA` | nullable | Message payload (null = tombstone) |
| headers | `JSONB` | nullable | Serialized header map including `_otel_` trace context |
| produced_at | `TIMESTAMPTZ` | NOT NULL DEFAULT now() | Production timestamp |

**Indexes** (created by TopicAdmin in Phase 1):
- BRIN index on `offset` (range queries for consumer fetch)
- B-tree index on `key` (for compacted topics only — compaction DELETE WHERE key = ?)

---

## Relationships

```
ProducerRecord ──produce()──► Topic Partition Record
                              (stored in topic_{name}_p{N} table)
                              
ProducerRecord ──produce()──► Inflight Offset Entry
                              (pgmq_inflight_offsets — lifecycle marker)

TopicConfig ◄──resolveTopicConfig()── pgmq_topics
                              (one-time lookup, then cached)

WatermarkTracker ──safeWatermark()──► pgmq_inflight_offsets + offset sequence
                              (MIN(inflight) - 1 OR is_called-aware sequence value)
```

---

## State Machine: Produce Operation

```
┌─────────────┐
│  START      │
└──────┬──────┘
       │ resolveTopicConfig() [cached lookup]
       ▼
┌─────────────────────────┐
│ OFFSET_ACQUIRED         │  nextval() — auto-commit, permanent
└──────┬──────────────────┘
       │
       ▼
┌─────────────────────────┐
│ INFLIGHT_REGISTERED     │  INSERT pgmq_inflight_offsets — auto-commit
└──────┬──────────────────┘  (visible to all sessions NOW)
       │
       ▼
┌─────────────────────────┐
│ TRANSACTION_OPEN        │  autoCommit = false
│  ├─ INSERT record       │
│  ├─ [DELETE old records] │  (compacted topics only)
│  └─ DELETE inflight     │
└──────┬──────────────────┘
       │
       ├─── COMMIT ───► ┌────────────┐
       │                │  SUCCESS   │  RecordAddress returned
       │                └────────────┘
       │
       └─── ROLLBACK ──► ┌─────────────────────┐
                         │  FAILED (stale)     │  Inflight marker persists
                         │  GC after 30s       │  until retention job
                         └─────────────────────┘
```

---

## State Machine: BatchAccumulator Lifecycle

```
┌──────────────────┐
│  OPEN            │  send() adds to channel
│  (accepting)     │
└──────┬───────────┘
       │ close() called
       ▼
┌──────────────────┐
│  CLOSING         │  channel.close() → drain loop flushes remaining
│  (draining)      │  send() throws ClosedSendChannelException
└──────┬───────────┘
       │ drainJob.join() completes
       ▼
┌──────────────────┐
│  CLOSED          │  All records flushed or reported via onError
└──────────────────┘
```

---

## Flush Trigger Logic (BatchAccumulator)

```
Batch assembly starts when first record arrives:
  deadline = now + lingerDuration

Loop:
  IF batch.size >= maxBatchSize → FLUSH
  IF now >= deadline → FLUSH
  ELSE: wait for next record or timeout

After FLUSH:
  producer.produceBatch(topicName, batch)
  On success: batch cleared
  On failure: onError(throwable, batch) → batch dropped
```
