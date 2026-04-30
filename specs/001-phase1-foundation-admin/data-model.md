# Data Model: Phase 1 — Foundation & Admin Bootstrap Layer

**Date**: 2026-05-01  
**Source**: LLD §2 (Flyway Migration), §3 (Internal Utilities), §3.1 (ConnectionManager), §4 (TopicAdmin)

---

## 1. Database Entities (Flyway-Managed Metadata)

These tables are created by `V1__create_metadata_tables.sql` and exist for the lifetime of the database.

### 1.1 pgmq_topics

Stores metadata about all created topics.

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| topic_name | TEXT | PRIMARY KEY | Matches `[a-z0-9_]+` |
| partition_count | SMALLINT | NOT NULL DEFAULT 4 | Range: 1..256 |
| compacted | BOOL | NOT NULL DEFAULT false | Enables inline compaction on produce |
| retention_ms | BIGINT | nullable | NULL = infinite retention |
| created_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | Creation timestamp |

**Validation rules**:
- `topic_name` must match regex `[a-z0-9_]+` (validated in application layer before DDL)
- `partition_count` must be 1..256 (validated in application layer)

**Relationships**:
- Referenced by `pgmq_consumer_groups.topic_name` (FK)
- Logically referenced by `pgmq_offsets.topic_name` (composite key)
- Logically referenced by `pgmq_partition_assignments.topic_name`

---

### 1.2 pgmq_consumer_groups

Stores consumer group configuration.

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | TEXT | PRIMARY KEY | Unique group identifier |
| topic_name | TEXT | NOT NULL, FK → pgmq_topics | Associated topic |
| initial_offset | TEXT | NOT NULL DEFAULT 'latest', CHECK IN ('earliest','latest') | Offset policy at creation |
| rebalance_delay_ms | INT | NOT NULL DEFAULT 500 | Delay before triggering rebalance |
| created_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | Creation timestamp |

**Validation rules**:
- `topic_name` must reference an existing topic (checked in application layer before insert)
- `initial_offset` constrained by CHECK to 'earliest' or 'latest'

**Relationships**:
- FK to `pgmq_topics(topic_name)`
- Referenced by `pgmq_group_members.group_id` (FK)
- Referenced by `pgmq_partition_assignments.group_id` (FK)
- Referenced by `pgmq_offsets.group_id` (FK)

---

### 1.3 pgmq_group_members

Tracks active consumer group members (used by rebalance in later phases; created in Phase 1 migration).

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | TEXT | NOT NULL, FK → pgmq_consumer_groups | Group this member belongs to |
| member_id | TEXT | NOT NULL | Unique member identifier (UUID) |
| status | TEXT | NOT NULL DEFAULT 'joining', CHECK IN ('joining','stable','leaving') | Member lifecycle state |
| rebalance_epoch | INT | NOT NULL DEFAULT 0 | Last known rebalance epoch |
| heartbeat_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | Last heartbeat timestamp |
| joined_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | Join timestamp |

**Primary Key**: `(group_id, member_id)`  
**Index**: `(group_id, heartbeat_at)` — for stale member detection

**State transitions** (future phases):
- `joining` → `stable` (after rebalance completes)
- `stable` → `leaving` (on graceful shutdown)
- Any → removed (stale member deletion after session timeout)

---

### 1.4 pgmq_partition_assignments

Records which consumer member owns which partition (used by rebalance in later phases; created in Phase 1 migration).

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | TEXT | NOT NULL, FK → pgmq_consumer_groups | Owning group |
| topic_name | TEXT | NOT NULL | Topic being consumed |
| partition_num | SMALLINT | NOT NULL | Partition number (0-indexed) |
| member_id | TEXT | NOT NULL | Assigned member |
| epoch | INT | NOT NULL DEFAULT 0 | Rebalance epoch of assignment |

**Primary Key**: `(group_id, topic_name, partition_num)`

---

### 1.5 pgmq_offsets

Tracks committed offsets per (group, topic, partition).

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | TEXT | NOT NULL, FK → pgmq_consumer_groups | Consumer group |
| topic_name | TEXT | NOT NULL | Topic name |
| partition_num | SMALLINT | NOT NULL | Partition number |
| committed_offset | BIGINT | NOT NULL DEFAULT -1 | Last committed offset |
| updated_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | Last update timestamp |

**Primary Key**: `(group_id, topic_name, partition_num)`

**Initialization rules** (Phase 1 scope):
- `EARLIEST` policy → `committed_offset = -1` for all partitions
- `LATEST` policy → `committed_offset = sequence.last_value` if `is_called=true`, else `last_value - 1`

**Update invariant** (future phases):
- Monotonically non-decreasing: `UPDATE ... WHERE committed_offset <= new_offset`

---

### 1.6 pgmq_inflight_offsets

Tracks in-flight producer offsets for watermark calculation (used by producer/consumer in later phases; created in Phase 1 migration).

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| topic_name | TEXT | NOT NULL | Topic name |
| partition_num | SMALLINT | NOT NULL | Partition number |
| offset | BIGINT | NOT NULL | Reserved offset |
| producer_id | TEXT | NOT NULL | Producer instance identifier |
| acquired_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | When offset was reserved |

**Primary Key**: `(topic_name, partition_num, offset)`  
**Index**: `(topic_name, partition_num, acquired_at)` — for stale marker GC

---

## 2. Dynamically-Created Entities (TopicAdmin DDL)

These are NOT Flyway-managed. Created by `TopicAdmin.createTopic()` using idempotent DDL.

### 2.1 Topic Parent Table

**Name**: `topic_{topicName}` (e.g., `topic_orders`)  
**Partitioned by**: `LIST (partition_num)`

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| partition_num | SMALLINT | NOT NULL | Partition routing key |
| offset | BIGINT | NOT NULL | Sequence-assigned offset |
| key | BYTEA | nullable | Message key (for compaction/routing) |
| value | BYTEA | nullable | Message payload (null = tombstone) |
| headers | JSONB | nullable | Message headers (includes _otel_ context) |
| produced_at | TIMESTAMPTZ | NOT NULL DEFAULT now() | Production timestamp |

---

### 2.2 Partition Tables

**Name**: `topic_{topicName}_p{n}` (e.g., `topic_orders_p0`)  
**Definition**: `PARTITION OF topic_{topicName} FOR VALUES IN (n)`

Each partition table inherits the parent schema.

---

### 2.3 Offset Sequences

**Name**: `topic_{topicName}_p{n}_offset_seq` (e.g., `topic_orders_p0_offset_seq`)  
**Start**: 1 (PostgreSQL default)  
**Behavior**: `nextval` called outside transactions; gaps from rollbacks are expected

---

### 2.4 BRIN Indexes

**Name**: `topic_{topicName}_p{n}_offset_brin`  
**On**: `topic_{topicName}_p{n} (offset)`  
**Type**: BRIN — efficient for monotonically increasing offsets

---

### 2.5 Key Indexes (Compacted Topics Only)

**Name**: `topic_{topicName}_p{n}_key_idx`  
**On**: `topic_{topicName}_p{n} (key)`  
**Type**: B-tree — supports inline compaction DELETE by key

---

## 3. Application-Layer Entities (Kotlin)

### 3.1 TopicConfig

```kotlin
data class TopicConfig(
    val topicName: String,        // [a-z0-9_]+
    val partitionCount: Int = 4,  // 1..256
    val compacted: Boolean = false,
    val retentionMs: Long? = null // null = infinite
)
```

**Validation**: `topicName` matches `[a-z0-9_]+`, `partitionCount` in 1..256

---

### 3.2 ConsumerGroupConfig

```kotlin
data class ConsumerGroupConfig(
    val groupId: String,
    val topicName: String,
    val initialOffset: InitialOffset = InitialOffset.LATEST,
    val rebalanceDelayMs: Int = 500
)

enum class InitialOffset { EARLIEST, LATEST }
```

**Validation**: `topicName` must reference an existing topic (runtime check)

---

### 3.3 TopicCreateResult (Sealed)

```kotlin
sealed class TopicCreateResult {
    data class Created(val config: TopicConfig) : TopicCreateResult()
    data class AlreadyExists(val existingConfig: TopicConfig) : TopicCreateResult()
}
```

---

### 3.4 ConsumerGroupCreateResult (Sealed)

```kotlin
sealed class ConsumerGroupCreateResult {
    data class Created(val config: ConsumerGroupConfig) : ConsumerGroupCreateResult()
    data class AlreadyExists(val existingConfig: ConsumerGroupConfig) : ConsumerGroupCreateResult()
}
```

---

### 3.5 AdvisoryLockClass (Constants)

```kotlin
object AdvisoryLockClass {
    const val TOPIC_DDL = 1
    const val PARTITION_CONSUMER = 2
    const val REBALANCE = 3
    const val RETENTION = 4
}
```

---

## 4. Entity Relationship Diagram

```
pgmq_topics (1) ←─── (N) pgmq_consumer_groups
                              │
                              ├── (N) pgmq_group_members
                              ├── (N) pgmq_partition_assignments
                              └── (N) pgmq_offsets

pgmq_inflight_offsets (standalone — no FK, keyed by topic+partition+offset)

topic_{name}          (parent partitioned table — dynamic DDL)
  └── topic_{name}_pN (partition tables — dynamic DDL)
        └── topic_{name}_pN_offset_seq (sequences — dynamic DDL)
```

---

## 5. Key Constraints Summary

| Constraint | Enforcement Layer | Timing |
|-----------|-------------------|--------|
| Topic name format `[a-z0-9_]+` | Application (Naming.validateTopicName) | Before DDL |
| Partition count 1..256 | Application (TopicAdmin.createTopic) | Before DDL |
| Topic must exist before group creation | Application (TopicAdmin.createConsumerGroup) | Before INSERT |
| Idempotent topic creation | DDL (`IF NOT EXISTS`) + DML (`ON CONFLICT DO NOTHING`) | During execution |
| Idempotent group creation | DML (`ON CONFLICT DO NOTHING`) | During execution |
| First-call-wins for topic config | `ON CONFLICT DO NOTHING` preserves existing row | During execution |
| Offset monotonicity | `UPDATE WHERE committed_offset <= ?` | During commit (future phases) |
| Advisory lock serialization | `pg_advisory_lock(class, key)` — blocking | During DDL |
