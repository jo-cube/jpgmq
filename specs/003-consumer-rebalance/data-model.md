# Data Model: Consumer Polling & Rebalance

**Feature**: 003-consumer-rebalance  
**Date**: 2026-05-15

## Entities

### ConsumerConfig

Configuration for a consumer instance. Immutable after construction.

| Field | Type | Default | Constraints | Description |
|-------|------|---------|-------------|-------------|
| groupId | `String` | — | must match existing `pgmq_consumer_groups` row | Consumer group to join |
| topicName | `String` | — | must match `[a-z0-9_]+` and exist in `pgmq_topics` | Topic to consume from |
| pollTimeoutMs | `Long` | 1000 | > 0 | Max time `poll()` blocks waiting for records (ms) |
| maxRecordsPerPartition | `Int` | 500 | > 0, <= 10000 | Max records returned per partition per poll |
| heartbeatIntervalMs | `Long` | 3000 | > 0 | Interval between heartbeat UPDATEs (ms) |
| sessionTimeoutMs | `Long` | 10000 | > heartbeatIntervalMs | Threshold for declaring a member stale (ms) |

**Validation Rules**:
- `sessionTimeoutMs > heartbeatIntervalMs` — enforced at construction, throws `IllegalArgumentException`
- Group must exist in `pgmq_consumer_groups` — validated during consumer initialization, throws `IllegalStateException`
- Topic name from config must match the topic registered for the group — throws `IllegalStateException` on mismatch

**State Transitions**: None (immutable data class)

---

### ConsumerRecord

A record returned from `poll()`. Application-facing representation.

| Field | Type | Constraints | Description |
|-------|------|-------------|-------------|
| topicName | `String` | NOT NULL | Topic the record belongs to |
| partitionNum | `Int` | 0..(partitionCount-1) | Partition within the topic |
| offset | `Long` | > 0 | Monotonic offset within the partition (may have gaps) |
| key | `ByteArray?` | nullable | Message key (null if producer sent without key) |
| value | `ByteArray?` | nullable | Message payload (null = tombstone) |
| headers | `Map<String, String>` | no `_otel_` prefix keys | User-defined metadata. Internal OTel keys stripped before exposure |
| producedAt | `Instant` | NOT NULL | Server-side timestamp from `produced_at` column |

**Invariants**:
- `headers` never contains keys starting with `_otel_` (stripped by `PartitionFetcher`)
- `offset > committed_offset` (consumer never returns already-committed records)
- `offset <= safeWatermark` (consumer never reads past inflight boundary)

**State Transitions**: None (immutable data class)

---

### MemberStatus (Enum)

The lifecycle state of a consumer within a group.

| Value | Description |
|-------|-------------|
| JOINING | Member registered, waiting for rebalance assignment |
| STABLE | Member has valid partition assignments and is actively polling |
| LEAVING | Member is shutting down, releasing locks and triggering final rebalance |

---

### Group Member (DB row: `pgmq_group_members`)

A membership row representing a live consumer instance.

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | `TEXT` | NOT NULL, FK→pgmq_consumer_groups | Consumer group identifier |
| member_id | `TEXT` | NOT NULL | UUID identifying this consumer instance |
| status | `TEXT` | NOT NULL, IN ('joining', 'stable', 'leaving') | Current lifecycle state |
| heartbeat_at | `TIMESTAMPTZ` | NOT NULL DEFAULT now() | Last heartbeat timestamp (server-side) |
| rebalance_epoch | `INT` | NOT NULL DEFAULT 0 | Last rebalance epoch this member is aware of |

**Primary Key**: `(group_id, member_id)`

**Lifecycle**:
1. INSERT with `status='joining'` during `join()`
2. UPDATE `status='stable'` + `rebalance_epoch=N` after rebalance completes
3. Heartbeat UPDATE of `heartbeat_at` every `heartbeatIntervalMs`
4. DELETE during graceful `leave()` or stale-member eviction

---

### Partition Assignment (DB row: `pgmq_partition_assignments`)

Maps partitions to consumer members for a group.

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | `TEXT` | NOT NULL | Consumer group |
| topic_name | `TEXT` | NOT NULL | Topic these assignments belong to |
| partition_num | `SMALLINT` | NOT NULL | Partition index |
| member_id | `TEXT` | NOT NULL | Assigned consumer member |
| epoch | `INT` | NOT NULL | Rebalance epoch that produced this assignment |

**Primary Key**: `(group_id, topic_name, partition_num)`

**Invariants**:
- Each partition assigned to exactly one member per epoch
- `epoch` is monotonically increasing (COALESCE(MAX(epoch), 0) + 1)
- Assignments rewritten atomically (DELETE all + INSERT new) under advisory lock

---

### Committed Offset (DB row: `pgmq_offsets`)

Tracks the last processed offset per (group, topic, partition).

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | `TEXT` | NOT NULL | Consumer group |
| topic_name | `TEXT` | NOT NULL | Topic |
| partition_num | `SMALLINT` | NOT NULL | Partition index |
| committed_offset | `BIGINT` | NOT NULL | Last processed offset |
| updated_at | `TIMESTAMPTZ` | NOT NULL DEFAULT now() | Last commit time |

**Primary Key**: `(group_id, topic_name, partition_num)`

**Invariants**:
- Rows pre-created by `createConsumerGroup()` (Phase 1) with correct initial offsets
- `committed_offset` is monotonically non-decreasing — enforced by `WHERE committed_offset <= ?` guard
- Committing offset <= current is a silent no-op (not an error)

---

### Consumer Group Config (DB row: `pgmq_consumer_groups` — existing from Phase 1)

| Column | Type | Constraints | Description |
|--------|------|-------------|-------------|
| group_id | `TEXT` | PK | Consumer group identifier |
| topic_name | `TEXT` | NOT NULL | Topic this group consumes |
| initial_offset | `TEXT` | NOT NULL, IN ('earliest', 'latest') | Initial offset policy |
| rebalance_delay_ms | `INT` | NOT NULL DEFAULT 500 | Delay before triggering rebalance after join |
| rebalance_epoch | `INT` | NOT NULL DEFAULT 0 | Global rebalance generation for heartbeat polling |

**Phase 3 Usage**: `rebalance_delay_ms` is read by `RebalanceCoordinator.join()` to determine the batch window.

---

## Relationships

```
ConsumerConfig ──constructs──► ConsumerImpl
                                  │
                                  ├── RebalanceCoordinator (memberId, groupId, topicName)
                                  │       │
                                  │       ├── pgmq_group_members (membership lifecycle)
                                  │       ├── pgmq_partition_assignments (assignment state)
                                  │       └── StickyRoundRobin (pure algorithm)
                                  │
                                  ├── MembershipHeartbeat (background loop)
                                  │       │
                                  │       ├── pgmq_group_members.heartbeat_at (UPDATE)
                                  │       └── pgmq_consumer_groups.rebalance_epoch (epoch check)
                                  │
                                  ├── Map<Int, PartitionFetcher> (one per assigned partition)
                                  │       │
                                  │       ├── Pinned Connection (session-scoped advisory lock)
                                  │       ├── topic_{name}_p{N} (raw JDBC SELECT)
                                  │       ├── WatermarkTracker.safeWatermark() (read boundary)
                                  │       └── OffsetStore.getCommitted() (start boundary)
                                  │
                                  └── OffsetStore (pooled connections)
                                          │
                                          └── pgmq_offsets (committed_offset CRUD)

JpgmqClient.consumer(config) ──creates──► ConsumerImpl

Consumer.poll() ──returns──► List<ConsumerRecord>
Consumer.commit(partition, offset) ──updates──► pgmq_offsets.committed_offset
```

---

## State Machine: Consumer Lifecycle

```
                    consumer(config) called
                           │
                           ▼
┌─────────────────────────────────────────┐
│  INITIALIZING                           │
│  • Validate group exists                │
│  • Validate topic matches               │
│  • Generate memberId (UUID)             │
└──────────────┬──────────────────────────┘
               │ validation passes
               ▼
┌─────────────────────────────────────────┐
│  JOINING                                │
│  • INSERT pgmq_group_members            │
│  • Wait rebalance_delay_ms              │
│  • Acquire rebalance advisory lock      │
│  • Compute assignments (sticky RR)      │
│  • Write assignments + epoch            │
│  • Release rebalance lock               │
│  • Acquire partition advisory locks     │
│  • Start PartitionFetchers              │
│  • Start MembershipHeartbeat            │
└──────────────┬──────────────────────────┘
               │ assignments applied
               ▼
┌─────────────────────────────────────────┐
│  STABLE                                 │◄──── heartbeat epoch triggers
│  • poll() fetches from assigned parts   │      applyNewAssignment() → back to STABLE
│  • commit() updates offsets             │
│  • heartbeat loop runs                  │
│  • epoch changes trigger re-apply       │
└──────────────┬──────────────────────────┘
               │ close() called OR SQLException on pinned conn
               ▼
┌─────────────────────────────────────────┐
│  LEAVING                                │
│  • Cancel heartbeat job                 │
│  • Release all partition advisory locks │
│  • Close pinned connections             │
│  • DELETE pgmq_group_members row        │
│  • Run final rebalance (no delay)       │
│  • Release all resources                │
└──────────────┬──────────────────────────┘
               │
               ▼
         ┌──────────┐
         │  CLOSED  │
         └──────────┘
```

---

## State Machine: Rebalance Round

```
┌──────────────────────────────┐
│  TRIGGER                     │  (join, stale detection, or leave)
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  ACQUIRE ADVISORY LOCK       │  pg_advisory_lock(REBALANCE, key) — blocking
│  (waiting if another         │  Other concurrent callers WAIT here
│   rebalance in progress)     │
└──────────────┬───────────────┘
               │ lock acquired
               ▼
┌──────────────────────────────┐
│  FETCH ACTIVE MEMBERS        │  SELECT from pgmq_group_members
│                              │  WHERE status IN ('joining', 'stable')
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  FETCH CURRENT ASSIGNMENTS   │  SELECT from pgmq_partition_assignments
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  COMPUTE STICKY ROUND-ROBIN  │  Pure function:
│  1. Retain valid pairs       │    member still active → keep
│  2. Collect freed partitions │    member left → partition freed
│  3. Sort by load             │    ascending by current count
│  4. Distribute round-robin   │    freed → least-loaded
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  WRITE ASSIGNMENTS           │  DELETE old + INSERT new (atomically)
│  epoch = MAX(epoch) + 1      │  New epoch on all rows
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  SET MEMBERS STABLE          │  UPDATE status='stable', rebalance_epoch=N
│                              │  For all active members
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  RELEASE ADVISORY LOCK       │  pg_advisory_unlock(REBALANCE, key)
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  APPLY MY ASSIGNMENT         │  Read my partitions from DB
│  • Release revoked locks     │  Close old pinned conns
│  • Acquire new locks         │  Open new pinned conns
│  • Start/stop fetchers       │  Adjust PartitionFetcher map
└──────────────────────────────┘
```

---

## State Machine: Heartbeat Loop

```
┌───────────────┐
│  delay(heartbeatIntervalMs)  │
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  UPDATE heartbeat_at = now() │  Own row in pgmq_group_members
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  CHECK EPOCH                 │  SELECT rebalance_epoch WHERE member_id = ?
│  IF db_epoch > local_epoch   │
│    → applyNewAssignment()    │  Non-coordinator convergence
└──────────────┬───────────────┘
               │
               ▼
┌──────────────────────────────┐
│  CHECK STALE MEMBERS         │  COUNT(*) WHERE heartbeat_at < now() - timeout
│  IF count > 0:               │    AND member_id != self
│    → DELETE stale members    │
│    → runRebalance()          │
└──────────────┬───────────────┘
               │
               ▼
         (loop back to delay)
```

---

## State Machine: Offset Commit

```
┌────────────────────┐
│  commit(part, off) │
└──────────┬─────────┘
           │
           ▼
┌────────────────────────────────────────────┐
│  UPDATE pgmq_offsets                       │
│  SET committed_offset = off                │
│  WHERE group_id = ? AND partition_num = ?  │
│    AND committed_offset <= off             │
└──────────┬─────────────────────────────────┘
           │
           ├── rows_updated = 1 → offset advanced
           │
           └── rows_updated = 0 → silent no-op (monotonicity)
```

---

## Advisory Lock Key Space (Phase 3 usage)

| Class | Constant | Key Formula | Purpose |
|-------|----------|-------------|---------|
| 3 | `REBALANCE` | `(groupId + topicName).hashCode()` | Serialize rebalance rounds per (group, topic) |
| 2 | `PARTITION_CONSUMER` | `(topicName.hashCode() shl 16) or (partitionNum and 0xFFFF)` | Ensure single consumer owns partition |

**Lock type per use case**:
- Rebalance: `pg_advisory_lock` (blocking) — callers wait
- Partition ownership: `pg_try_advisory_lock` (non-blocking) — verifies no conflict

---

## Epoch Convergence Protocol

```
Coordinator path (member that holds rebalance lock):
  1. Computes new assignment
  2. Writes epoch=N to pgmq_partition_assignments
  3. Writes rebalance_epoch=N to pgmq_group_members for ALL active members
  4. Sets own currentEpoch=N
  5. Calls applyMyAssignment()

Non-coordinator path (other members):
  1. Heartbeat loop runs on interval
  2. SELECT rebalance_epoch FROM pgmq_group_members WHERE member_id = self
  3. IF db_epoch > local currentEpoch:
       → applyNewAssignment(db_epoch)
       → Sets currentEpoch = db_epoch
       → Re-reads own partition assignments
       → Adjusts locks/fetchers
```

**Convergence guarantee**: All members detect the new epoch within one heartbeat interval after the coordinator writes it.
