# Research: Consumer Polling & Rebalance

**Phase 0 Output** | **Date**: 2026-05-15 | **Spec**: `specs/003-consumer-rebalance/spec.md`

---

## 1. Current State Assessment

### What exists (Phase 1 + Phase 2)

| Component | File | Status |
|-----------|------|--------|
| `ConnectionManager` | `connection/ConnectionManager.kt` | Complete — `withPooledConnection()` + `acquirePinnedConnection()` + `close()` |
| `AdvisoryLocks` | `internal/AdvisoryLocks.kt` | Complete — all lock classes (1–4), `advisoryLock()`, `tryAdvisoryLock()`, `releaseAdvisoryLock()` |
| `WatermarkTracker` | `watermark/WatermarkTracker.kt` | Complete — `safeWatermark(conn, topic, partition)` on any Connection |
| `Instrumentation` | `otel/Instrumentation.kt` | Partial — has producer metrics + trace inject/extract. Missing: `recordConsumerLag`, `pollLatency`, `rebalanceCounter` |
| `HeaderCodec` | `internal/HeaderCodec.kt` | Complete — `toJson()` + `fromJson()` for JSONB header serialization |
| `TopicAdmin` | `admin/TopicAdmin.kt` | Complete — `createTopic()`, `createConsumerGroup()` with `is_called`-aware initial offsets |
| `ProducerImpl` | `producer/ProducerImpl.kt` | Complete — single + batch produce with inflight watermark protocol |
| `JpgmqClient` | `JpgmqClient.kt` | Partial — has `producer()` factory, missing `consumer()` factory and `CoroutineScope` |
| `Naming` | `internal/Naming.kt` | Complete — all table/sequence naming utilities |

### Gaps identified for Phase 3

1. **JpgmqClient missing CoroutineScope**: LLD §11 shows `scope: CoroutineScope` as a constructor parameter. Current implementation doesn't have this. Phase 3 needs it for heartbeat coroutines.
2. **JpgmqClient missing `consumer()` factory**: Must be added.
3. **Instrumentation missing consumer metrics**: Need `recordConsumerLag(groupId, topic, partition, lag)`, `pollLatency` histogram, and `rebalanceCounter`.
4. **No consumer/rebalance packages yet**: All Phase 3 code is greenfield.

---

## 2. Clarifications Resolved

These were identified as potential ambiguities and resolved by cross-referencing the LLD and spec.

### Q1: How is `memberId` generated?

**Resolution**: UUID. The LLD §8 shows `memberId: String` as a constructor parameter of `RebalanceCoordinator`. Following the same pattern as `producerId` in `ProducerImpl` (which uses `UUID.randomUUID().toString()`), the consumer generates its member ID at construction time.

### Q2: Where does the consumer read `rebalance_delay_ms` from?

**Resolution**: From `pgmq_consumer_groups` table during join. The `ConsumerConfig` does NOT include `rebalanceDelayMs` (that belongs to the group definition, not the per-consumer config). The `RebalanceCoordinator.join()` reads it from the database:

```sql
SELECT rebalance_delay_ms FROM pgmq_consumer_groups WHERE group_id = ?
```

### Q3: How is epoch determined during `writeAssignments()`?

**Resolution**: `MAX(epoch) + 1` from `pgmq_partition_assignments` for the current (group, topic). If no rows exist (first assignment), epoch starts at 1. The epoch is written both to `pgmq_partition_assignments.epoch` and `pgmq_group_members.rebalance_epoch`.

```sql
SELECT COALESCE(MAX(epoch), 0) + 1 FROM pgmq_partition_assignments
WHERE group_id = ? AND topic_name = ?
```

### Q4: What happens when `PartitionFetcher.fetch()` encounters a closed/failed pinned connection?

**Resolution**: The JDBC call throws `SQLException`. The consumer detects this and triggers a rejoin (re-register membership, run rebalance). This aligns with the spec edge case: "pinned connection fails mid-poll → advisory lock auto-released → consumer detects failure → triggers rejoin."

Implementation: `ConsumerImpl.poll()` wraps fetcher calls in try/catch. On `SQLException` from a pinned connection, it transitions to JOINING state and calls `coordinator.join()` again.

### Q5: Should `OffsetStore.getCommitted()` use the pinned connection or pooled?

**Resolution**: Pooled. The LLD §7 shows `OffsetStore` injected with `ConnectionManager` and all its methods use `connectionManager.withPooledConnection`. The pinned connection is exclusively for the partition table query (the hot path) and the watermark query. This is intentional: the offset read is a simple PK lookup on a metadata table and doesn't need session affinity.

### Q6: Thread/coroutine safety of `RebalanceCoordinator` fields

**Resolution**: `currentEpoch`, `assignedPartitions`, and `status` are all `@Volatile`. They are written only during rebalance (which is serialized by advisory lock) or during `applyNewAssignment()`. The heartbeat coroutine reads them. `@Volatile` provides visibility without requiring locks because:
- Only one writer at a time (advisory lock serializes rebalance; epoch apply is triggered by single heartbeat loop)
- Readers (poll(), assignedPartitions(), lag()) tolerate stale reads during brief transition windows

### Q7: How does the consumer validate that the group and topic exist?

**Resolution**: During `ConsumerImpl` construction (before `coordinator.join()`), query `pgmq_consumer_groups`:

```sql
SELECT topic_name FROM pgmq_consumer_groups WHERE group_id = ?
```

If no row, throw `IllegalStateException("Consumer group '$groupId' does not exist. Call createConsumerGroup() first.")`. Also verify `topic_name` matches `ConsumerConfig.topicName`.

### Q8: Can multiple consumers in different groups consume the same topic?

**Resolution**: Yes. Advisory lock keys use `(groupId + topicName).hashCode()` for rebalance and partition ownership is per-group. Different groups have independent locks, assignments, and offsets.

### Q9: What is the poll loop strategy (busy-loop vs. sleep)?

**Resolution**: Polling uses a time-bounded loop with `delay()` between attempts:

```kotlin
suspend fun poll(): List<ConsumerRecord> {
    if (status != STABLE) return emptyList()
    val deadline = System.currentTimeMillis() + config.pollTimeoutMs
    while (System.currentTimeMillis() < deadline) {
        val records = fetchFromAllPartitions()
        if (records.isNotEmpty()) return records
        delay(100) // avoid busy-spin; 100ms is a reasonable default between poll attempts
    }
    return emptyList()
}
```

The 100ms inter-poll delay is internal and not user-configurable. It balances latency (~100ms worst case) vs CPU waste.

### Q10: When `Consumer.close()` is called, what if `runRebalance()` in step 5 blocks because another rebalance is in progress?

**Resolution**: Acceptable. The blocking advisory lock for rebalance is held only during the assignment computation (sub-second). `close()` is documented as potentially blocking briefly. Callers who need bounded shutdown should close within `withTimeout()`.

---

## 3. Technical Risks & Mitigations

| Risk | Severity | Mitigation |
|------|----------|------------|
| Pinned connection exhaustion (256 partitions × consumers) | Medium | Document: each consumer holds 1 pinned conn per assigned partition. Connection count = total partitions across all consumers on this JVM. PostgreSQL `max_connections` must accommodate this. |
| Stale inflight blocking reads indefinitely (producer crash + retention not running) | Medium | Retention job is deferred in this phase. Document in known limitations. Worst case: reads blocked up to 90s (30s threshold + 60s retention interval). |
| Heartbeat UPDATE contention under many consumers | Low | Each consumer updates only its own row (PK lookup). No row contention between consumers. |
| Rebalance thundering herd (N consumers join simultaneously) | Low | `rebalance_delay_ms` (default 500ms) batches joiners. Advisory lock serializes. At most one rebalance per lock acquisition. |
| Clock skew between consumer JVMs | None | All timestamp logic uses PostgreSQL `now()` (server-side). No client-side timestamps in stale detection. |
| Hash collision in advisory lock keys | Low | `partitionKey()` uses `(topicName.hashCode() shl 16) or (partitionNum and 0xFFFF)`. Collision = two unrelated partitions share a lock → mutual exclusion instead of concurrent access. Incorrect but safe (causes unnecessary blocking, not data corruption). |
| `applyMyAssignment()` racing with `poll()` | Medium | `@Volatile assignedPartitions` + status gate in poll. If assignment changes mid-fetch, consumer returns partial results from old assignment. Next poll uses new assignment. No data corruption — at worst a brief gap or double-read (idempotent processing expected). |

---

## 4. Dependency Analysis

### New dependencies required: NONE

All required libraries are already in `build.gradle.kts`:
- `kotlinx-coroutines-core` — for heartbeat loop, poll timeout delay
- `postgresql` JDBC driver — for raw JDBC fetch path
- `HikariCP` — pooled connections (existing)
- `opentelemetry-api` — consumer metrics (extend existing Instrumentation)
- `mockk` — unit test mocks
- `junit-jupiter` — test framework

### Internal dependencies (Phase 3 consumes from Phase 1+2)

```
ConsumerImpl
  ├── ConnectionManager (Phase 1) — acquirePinnedConnection(), withPooledConnection()
  ├── WatermarkTracker (Phase 2) — safeWatermark(conn, topic, partition)
  ├── Instrumentation (Phase 2) — extractTraceContext(), recordConsumerLag() [NEW]
  ├── HeaderCodec (Phase 2) — fromJson() for parsing headers column
  ├── Naming (Phase 1) — partitionTable() for fetch query
  ├── AdvisoryLocks (Phase 1) — partitionKey(), rebalanceKey()
  └── OffsetStore [NEW] — getCommitted(), commit(), commitAll()

RebalanceCoordinator
  ├── ConnectionManager — withPooledConnection() for membership + assignment queries
  ├── AdvisoryLocks — advisoryLock(REBALANCE, key), tryAdvisoryLock(PARTITION_CONSUMER, key)
  └── StickyRoundRobin [NEW] — pure function, no deps

MembershipHeartbeat
  ├── ConnectionManager — withPooledConnection() for heartbeat UPDATE + epoch SELECT
  └── RebalanceCoordinator — runRebalance(), applyNewAssignment()
```

---

## 5. Implementation Order (Dependency-Driven)

The implementation must proceed bottom-up (leaf dependencies first):

```
Phase 3a: Data models + pure logic (no DB, unit-testable)
  1. ConsumerConfig.kt — data class
  2. ConsumerRecord.kt — data class
  3. StickyRoundRobin.kt — pure algorithm
  4. Consumer.kt — interface only

Phase 3b: Stateful components (DB interaction, integration-testable)
  5. OffsetStore.kt — read/write offsets (pooled connections)
  6. PartitionFetcher.kt — raw JDBC fetch (pinned connection)
  7. RebalanceCoordinator.kt — join, leave, assignment
  8. MembershipHeartbeat.kt — background coroutine

Phase 3c: Orchestration + wiring
  9. ConsumerImpl.kt — ties it all together
  10. JpgmqClient updates — consumer() factory, CoroutineScope
  11. Instrumentation updates — consumer metrics

Phase 3d: Tests
  12. StickyRoundRobinTest.kt — unit
  13. OffsetStoreTest.kt — unit (mock ConnectionManager)
  14. ConsumerIntegrationTest.kt — poll, commit, resume, lag, timeout
  15. RebalanceCoordinatorIntegrationTest.kt — join, rebalance, leave, crash, epoch
  16. ProducerConsumerE2ETest.kt — full loop
  17. RebalanceE2ETest.kt — multi-consumer, crash recovery
```

---

## 6. SQL Queries Catalog

All SQL used by Phase 3 components, documented for review.

### OffsetStore

```sql
-- getCommitted
SELECT committed_offset FROM pgmq_offsets
WHERE group_id = ? AND topic_name = ? AND partition_num = ?

-- commit (monotonic guard)
UPDATE pgmq_offsets
SET committed_offset = ?, updated_at = now()
WHERE group_id = ? AND topic_name = ? AND partition_num = ?
  AND committed_offset <= ?

-- commitAll (same UPDATE in a transaction, one per partition)
```

### PartitionFetcher

```sql
-- fetch (hot path — raw JDBC on pinned connection)
SELECT partition_num, offset, key, value, headers, produced_at
FROM topic_{name}_p{n}
WHERE offset > ?
  AND offset <= ?
ORDER BY offset
LIMIT ?
```

### RebalanceCoordinator

```sql
-- insertMembership
INSERT INTO pgmq_group_members (group_id, member_id, status)
VALUES (?, ?, 'joining')

-- deleteMembership
DELETE FROM pgmq_group_members WHERE group_id = ? AND member_id = ?

-- fetchActiveMembers
SELECT member_id FROM pgmq_group_members
WHERE group_id = ? AND status IN ('joining', 'stable')

-- fetchCurrentAssignments
SELECT partition_num, member_id FROM pgmq_partition_assignments
WHERE group_id = ? AND topic_name = ?

-- writeAssignments (inside rebalance lock)
-- Step 1: get next epoch
SELECT COALESCE(MAX(epoch), 0) + 1 FROM pgmq_partition_assignments
WHERE group_id = ? AND topic_name = ?

-- Step 2: clear old assignments
DELETE FROM pgmq_partition_assignments
WHERE group_id = ? AND topic_name = ?

-- Step 3: insert new assignments
INSERT INTO pgmq_partition_assignments
    (group_id, topic_name, partition_num, member_id, epoch)
VALUES (?, ?, ?, ?, ?)

-- setAllMembersStable
UPDATE pgmq_group_members
SET status = 'stable', rebalance_epoch = ?
WHERE group_id = ? AND member_id = ANY(?)

-- readMyAssignment (for applyMyAssignment)
SELECT partition_num FROM pgmq_partition_assignments
WHERE group_id = ? AND topic_name = ? AND member_id = ?

-- readRebalanceDelayMs (during join)
SELECT rebalance_delay_ms FROM pgmq_consumer_groups WHERE group_id = ?
```

### MembershipHeartbeat

```sql
-- updateHeartbeat
UPDATE pgmq_group_members SET heartbeat_at = now()
WHERE group_id = ? AND member_id = ?

-- checkEpochChange
SELECT rebalance_epoch FROM pgmq_group_members
WHERE group_id = ? AND member_id = ?

-- checkForStaleMembers (count)
SELECT count(*) FROM pgmq_group_members
WHERE group_id = ?
  AND member_id != ?
  AND heartbeat_at < now() - make_interval(secs => ? / 1000.0)

-- deleteStaleMembers (excludes self)
DELETE FROM pgmq_group_members
WHERE group_id = ?
  AND member_id != ?
  AND heartbeat_at < now() - make_interval(secs => ? / 1000.0)
```

### Consumer validation (during construction)

```sql
-- validate group exists and get topic
SELECT topic_name FROM pgmq_consumer_groups WHERE group_id = ?

-- get partition count
SELECT partition_count FROM pgmq_topics WHERE topic_name = ?
```

---

## 7. Invariant Verification Plan

How each invariant from LLD §14 is tested in Phase 3:

| Invariant | Test Strategy | Test File |
|-----------|---------------|-----------|
| Committed offset monotonically non-decreasing | Unit: commit 10, then 5, verify still 10 | `OffsetStoreTest.kt` |
| Consumer never reads offset > watermark | Integration: register inflight, poll, verify bounded | `ConsumerIntegrationTest.kt` |
| Consumer never reads offset <= committed_offset | Integration: commit 5, produce 1–10, poll, verify starts at 6 | `ConsumerIntegrationTest.kt` |
| Pinned connections never returned to pool | Architecture: `acquirePinnedConnection()` bypasses HikariCP | Code review + `ConnectionManager` existing impl |
| Pinned connection close releases advisory lock | Integration: acquire lock, close conn, verify lock available | `RebalanceCoordinatorIntegrationTest.kt` |
| Only one consumer per group holds partition lock | Integration: two consumers, same group, verify `tryAdvisoryLock` returns false for the other | `RebalanceCoordinatorIntegrationTest.kt` |
| One rebalance at a time per (group, topic) | Integration: concurrent rebalance attempts, verify serialization | `RebalanceCoordinatorIntegrationTest.kt` |
| Epoch monotonically increases | Integration: multiple rebalances, verify epoch 1, 2, 3... | `RebalanceCoordinatorIntegrationTest.kt` |
| Members converge within one heartbeat | E2E: trigger rebalance, verify non-coordinator picks up within heartbeat interval | `RebalanceE2ETest.kt` |
| Stale deletion never self-evicts | Integration: single member with expired heartbeat, verify it is NOT deleted | `RebalanceCoordinatorIntegrationTest.kt` |
| Crash detection within sessionTimeout + heartbeat | E2E: close pinned conn (crash sim), wait, verify reassignment | `RebalanceE2ETest.kt` |

---

## 8. JpgmqClient Changes Required

The current `JpgmqClient` needs these modifications:

1. **Add `CoroutineScope`** as a constructor parameter (with default: `CoroutineScope(SupervisorJob() + Dispatchers.IO)`)
2. **Add `consumer(config: ConsumerConfig): Consumer`** factory method
3. **Update `close()`** to cancel the scope before closing ConnectionManager
4. **Update Builder** to accept optional `coroutineScope` parameter

This aligns the implementation with LLD §11.

---

## 9. Instrumentation Extensions Required

Add to `Instrumentation.kt`:

```kotlin
// New metrics for Phase 3
private val consumerLagGauge = meter.gaugeBuilder("jpgmq.consumer.lag")
    .setDescription("Watermark minus committed offset per partition")
    .setUnit("records")
    .ofLongs()
    .build()

private val pollLatencyHistogram = meter.histogramBuilder("jpgmq.consumer.poll_latency_ms")
    .setDescription("Time spent in poll() including timeout waiting")
    .setUnit("ms")
    .build()

private val rebalanceCounter = meter.counterBuilder("jpgmq.rebalance.count")
    .setDescription("Number of rebalance rounds executed")
    .build()

fun recordConsumerLag(groupId: String, topicName: String, partitionNum: Int, lag: Long) { ... }
fun recordPollLatency(durationMs: Double) { ... }
fun recordRebalance() { ... }
```

---

## 10. Known Limitations (This Phase)

1. **No retention job**: Stale inflight markers from crashed producers are not cleaned up by the consumer. Reads may be blocked for up to ~90s worst case (30s GC threshold + 60s retention interval default). Documented in spec assumptions.
2. **No connection failure auto-recovery**: If the HikariCP pool itself becomes unhealthy (all connections lost), the consumer fails permanently. Recovery requires creating a new consumer instance.
3. **No backpressure from consumer to producer**: If consumers fall behind, there is no flow control mechanism. Lag will grow unbounded until the consumer catches up or retention deletes old records.
4. **Single topic per consumer**: Per LLD §14 "v1 Scope Discipline" — no multi-topic subscription.
5. **No exactly-once semantics**: At-least-once only. Duplicate processing is possible on crash between process and commit.

---

## 11. Open Questions (None Blocking)

All questions have been resolved. No items are blocking Phase 1 design generation.
