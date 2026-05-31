# Feature Specification: Consumer Polling & Rebalance

**Feature Branch**: `003-consumer-rebalance`  
**Created**: 2026-05-15  
**Status**: Draft  
**Input**: User description: "Build Phase 3 of jpgmq: consumer polling, committed offsets, consumer-group membership, heartbeats, and rebalancing."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Single Consumer Polls and Commits (Priority: P1)

A library user creates a consumer for a group and topic, polls for records, processes them, and commits offsets. On restart, the consumer resumes from the committed position without re-processing records.

**Why this priority**: This is the core consume-process-commit loop — the fundamental value proposition of a consumer. Without this, nothing else in this phase is useful.

**Independent Test**: Can be fully tested by producing records, polling them, committing offsets, recreating the consumer, and verifying it resumes from the committed position.

**Acceptance Scenarios**:

1. **Given** a topic with 4 partitions and records produced at offsets 1–10 per partition, **When** a consumer in an 'earliest' group polls, **Then** it receives records starting from offset 1.
2. **Given** a consumer that has committed offset 5 on partition 0, **When** the consumer restarts and polls, **Then** it receives records starting from offset 6.
3. **Given** a consumer calls poll() with no new records available, **When** pollTimeoutMs elapses, **Then** poll() returns an empty list without blocking indefinitely.
4. **Given** a consumer group created with 'latest' initial offset on a topic that already has records at offsets 1–10, **When** a consumer polls, **Then** it receives only records produced after group creation.

---

### User Story 2 - Watermark-Safe Polling (Priority: P1)

Consumers never read past the inflight watermark. If a producer has registered an inflight offset, consumers cannot see records at or beyond that offset until the producer commits.

**Why this priority**: Correctness of the at-least-once delivery guarantee depends on consumers never observing uncommitted producer records.

**Independent Test**: Produce a record with the inflight marker visible, then poll from a consumer and verify the record is not returned until the producer transaction commits.

**Acceptance Scenarios**:

1. **Given** a producer has registered inflight offset 5 on partition 0 but has not committed, **When** a consumer polls partition 0, **Then** it receives records only up to offset 4.
2. **Given** an inflight offset at 3 and records at offsets 1–10, **When** the consumer polls, **Then** records 1 and 2 are returned (watermark = min(inflight) - 1 = 2).
3. **Given** no inflight offsets exist and the sequence last_value is 10, **When** a consumer polls, **Then** it can receive all records up to offset 10.

---

### User Story 3 - Multi-Consumer Rebalance and Partition Assignment (Priority: P1)

Multiple consumers in the same group share partitions via sticky round-robin assignment. When consumers join or leave, partitions are redistributed while preserving existing assignments where possible.

**Why this priority**: Horizontal scaling of consumers is a core capability. Without rebalance, only single-consumer operation is possible.

**Independent Test**: Start 2 consumers for a 4-partition topic, verify each gets 2 partitions. Add a 3rd consumer, verify redistribution. Remove one, verify reassignment.

**Acceptance Scenarios**:

1. **Given** a topic with 4 partitions, **When** 2 consumers join the same group, **Then** each consumer is assigned exactly 2 partitions (4 total assignments, no overlaps).
2. **Given** 2 consumers each owning 2 partitions, **When** a 3rd consumer joins, **Then** partitions are redistributed (sticky: existing assignments preserved where possible, freed partitions go to the least-loaded member).
3. **Given** 3 consumers, **When** one gracefully leaves, **Then** its partitions are redistributed to the remaining 2 consumers within one heartbeat interval.
4. **Given** a consumer that just joined (status='joining'), **When** it calls poll(), **Then** it returns an empty list until the rebalance completes and status becomes 'stable'.

---

### User Story 4 - Heartbeat and Stale Member Detection (Priority: P2)

Consumers send periodic heartbeats. If a consumer crashes (stops heartbeating), other members detect it as stale, remove it, and trigger a rebalance to reassign its partitions.

**Why this priority**: Crash recovery is essential for production reliability but depends on the core poll/commit and rebalance mechanisms being functional first.

**Independent Test**: Start 2 consumers, forcibly kill one's connection (simulating crash), wait for session timeout, verify the surviving consumer detects the stale member, removes it, and acquires all partitions.

**Acceptance Scenarios**:

1. **Given** a consumer that has not heartbeated for longer than sessionTimeoutMs, **When** another active consumer checks for stale members, **Then** the stale member is deleted from pgmq_group_members.
2. **Given** a stale member is detected, **When** the detecting member triggers rebalance, **Then** the stale member's partitions are reassigned to active members.
3. **Given** a consumer with a temporarily delayed heartbeat (still within timeout), **When** stale-member detection runs, **Then** the consumer is NOT removed (the DELETE explicitly excludes the detecting member's own member_id).
4. **Given** consumer A detects consumer B as stale, **When** the stale-member deletion runs, **Then** consumer A never self-evicts regardless of its own heartbeat timing.

---

### User Story 5 - Epoch-Based Assignment Propagation (Priority: P2)

When a rebalance occurs (triggered by any member), all other members converge on the new assignment within one heartbeat interval by detecting the epoch change.

**Why this priority**: Correctness of distributed assignment requires all members to converge, but this is a refinement of the basic rebalance mechanism.

**Independent Test**: Trigger a rebalance from consumer A, verify that consumer B (not the rebalance coordinator) picks up the new assignments on its next heartbeat cycle.

**Acceptance Scenarios**:

1. **Given** the current rebalance epoch is 1, **When** a rebalance completes writing epoch 2 to all members, **Then** non-coordinator members detect epoch 2 > local epoch 1 during their next heartbeat and re-apply assignments.
2. **Given** epoch changes from 1 to 2 with new assignments, **When** a member applies the new assignment, **Then** it releases advisory locks for revoked partitions and acquires locks for newly assigned partitions.
3. **Given** a member that misses multiple epochs (e.g., local=1, DB=3), **When** it checks on heartbeat, **Then** it applies the latest assignment (epoch 3) directly.

---

### User Story 6 - Offset Commit Monotonicity (Priority: P2)

Committing an offset that is less than or equal to the currently committed offset is a silent no-op. Offsets only move forward.

**Why this priority**: Prevents accidental offset regression which would cause duplicate processing, but relies on the basic commit mechanism working first.

**Independent Test**: Commit offset 10, then commit offset 5, then read the committed offset and verify it is still 10.

**Acceptance Scenarios**:

1. **Given** committed_offset for a partition is 10, **When** a consumer commits offset 5, **Then** committed_offset remains 10 (no error is raised).
2. **Given** committed_offset is 10, **When** a consumer commits offset 10 (equal), **Then** committed_offset remains 10 (no error).
3. **Given** committed_offset is 10, **When** a consumer commits offset 15, **Then** committed_offset becomes 15.
4. **Given** a consumer polled a record and then lost that partition during a rebalance, **When** it tries to commit that partition, **Then** the commit is rejected because the partition is no longer assigned to that consumer.

---

### User Story 7 - Partition Lock Lifecycle with Pinned Connections (Priority: P2)

Partition ownership is enforced by session-scoped advisory locks held on pinned connections. These connections are never returned to the HikariCP pool. When ownership is revoked or the connection drops, the lock is automatically released.

**Why this priority**: Correctness of exclusive partition ownership depends on this, but it is infrastructure underlying the rebalance mechanism.

**Independent Test**: Assign a partition to a consumer, verify the advisory lock is held. Simulate connection close, verify the lock is released and another consumer can acquire it.

**Acceptance Scenarios**:

1. **Given** consumer A holds partition 0's advisory lock on a pinned connection, **When** consumer B attempts to acquire the same lock, **Then** it cannot acquire it (returns false or blocks).
2. **Given** consumer A's pinned connection is closed (crash simulation), **When** consumer B attempts the advisory lock, **Then** it succeeds (Postgres released the session-scoped lock).
3. **Given** a rebalance revokes partition 2 from consumer A, **When** the revocation is applied, **Then** the pinned connection for partition 2 is closed and the advisory lock is released.

---

### User Story 8 - Lag Reporting and Assigned Partitions (Priority: P3)

Consumers expose lag (watermark - committed_offset per assigned partition) and the set of currently assigned partitions for observability purposes.

**Why this priority**: Observability is valuable but not critical for functional correctness.

**Independent Test**: Produce records, poll a subset, and verify lag() returns the expected gap. Verify assignedPartitions() matches the partition set from the latest rebalance.

**Acceptance Scenarios**:

1. **Given** watermark is 10 and committed_offset is 5 for partition 0, **When** lag() is called, **Then** it returns {0: 5}.
2. **Given** a consumer is assigned partitions {0, 2}, **When** assignedPartitions() is called, **Then** it returns the set {0, 2}.
3. **Given** a consumer has not yet stabilized (status='joining'), **When** assignedPartitions() is called, **Then** it returns an empty set.
4. **Given** a consumer has not yet stabilized (status='joining'), **When** lag() is called, **Then** it returns an empty map.

---

### Edge Cases

- What happens when a consumer polls during an active rebalance? Returns empty list (status='joining').
- What happens when a partition is revoked after poll but before commit? Commit is rejected for that partition; callers should handle this rebalance race and rely on at-least-once redelivery.
- What happens when the only consumer in a group leaves? Assignments are cleared (no partitions assigned to anyone).
- What happens when a consumer group has more consumers than partitions? Extra consumers get zero partitions assigned and poll() returns empty.
- What happens when a pinned connection fails mid-poll (network partition)? The advisory lock is auto-released by Postgres; the consumer detects the failure and triggers rejoin.
- What happens if two members simultaneously detect the same stale member? The rebalance advisory lock serializes execution; the second rebalance is a no-op if the stale member is already removed.
- What happens when all members crash simultaneously? No heartbeats remain. The first member to restart and join sees no stale members (they were never cleaned up), but `createConsumerGroup` offsets persist, so it resumes from last committed position.

## Clarifications

### Session 2026-05-15

- Q: Should Consumer.join() happen eagerly during construction or lazily on first poll()? → A: Eager — join() executes during JpgmqClient.consumer(); consumer is STABLE before being returned to caller.
- Q: What is the exact shutdown ordering when Consumer.close() is called? → A: Cancel heartbeat → stop PartitionFetchers → close pinned connections (releasing locks) → delete membership → trigger rebalance.
- Q: When applying a new assignment, should revoked partitions be fully released before acquiring new ones? → A: Sequential — fully release all revoked partitions (stop fetcher, close pinned conn) first, then acquire all new partition locks and start fetchers.
- Q: Where should the mapping from partition number to pinned connection be tracked? → A: RebalanceCoordinator owns a Map<Int, PartitionFetcher> where each fetcher holds its pinned connection. ConnectionManager remains a low-level connection factory without partition-assignment awareness.
- Q: What should lag() return when the consumer is in JOINING state? → A: Empty map {} — consistent with assignedPartitions() returning empty set during joining.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: System MUST provide a `Consumer` interface with `poll()`, `commit()`, `commitAll()`, `lag()`, and `assignedPartitions()` methods. Consumer construction (`JpgmqClient.consumer()`) eagerly executes `join()` — the returned consumer is in STABLE state with partitions assigned before the factory method returns.
- **FR-002**: System MUST implement `ConsumerConfig` with configurable `groupId`, `topicName`, `pollTimeoutMs`, `maxRecordsPerPartition`, `heartbeatIntervalMs`, and `sessionTimeoutMs`.
- **FR-003**: System MUST implement `ConsumerRecord` containing `topicName`, `partitionNum`, `offset`, `key`, `value`, `headers` (with `_otel_` keys stripped), and `producedAt`.
- **FR-004**: System MUST implement `OffsetStore` that reads and writes committed offsets with monotonicity enforcement (backward/equal commits are silent no-ops).
- **FR-005**: System MUST implement `PartitionFetcher` that queries records from a single partition using a pinned connection, respecting the watermark upper bound and committed_offset lower bound.
- **FR-006**: System MUST implement `RebalanceCoordinator` supporting join (with rebalance_delay_ms pause), sticky round-robin assignment, and graceful leave.
- **FR-007**: System MUST implement `MembershipHeartbeat` that periodically updates heartbeat_at, detects epoch changes (triggering assignment re-application), detects stale members, and triggers rebalance when stale members are found.
- **FR-008**: System MUST enforce partition ownership via session-scoped advisory locks (class=2) held on pinned connections that are never returned to the HikariCP pool. When applying new assignments, revoked partitions MUST be fully released (fetcher stopped, pinned connection closed) before acquiring locks for newly assigned partitions (sequential, not concurrent).
- **FR-009**: System MUST ensure stale-member deletion never self-evicts the current member (DELETE always excludes own member_id).
- **FR-010**: System MUST pause fetching (return empty from poll()) while consumer status is 'joining' (not yet stable).
- **FR-011**: System MUST propagate rebalance assignments to all members within one heartbeat interval via epoch-based polling.
- **FR-012**: System MUST use blocking advisory lock (pg_advisory_lock, class=3) to serialize rebalance execution per (group, topic).
- **FR-013**: System MUST implement `lag()` returning watermark - committed_offset per assigned partition. Returns an empty map when the consumer is in JOINING state or has no partitions assigned.
- **FR-014**: System MUST implement `assignedPartitions()` returning the current partition set.
- **FR-015**: System MUST implement `Consumer.close()` with the following ordered shutdown sequence: (1) cancel heartbeat coroutine, (2) stop all PartitionFetchers, (3) close pinned connections (releasing advisory locks), (4) delete membership row, (5) trigger rebalance for remaining group members.

### Key Entities

- **Consumer**: Represents a single consumer instance within a group, polling records and committing offsets.
- **ConsumerRecord**: An individual message fetched from a partition, with metadata.
- **OffsetStore**: Manages the committed_offset state per (group, topic, partition) with monotonic-only advancement.
- **PartitionFetcher**: Executes range queries on a single partition table via a pinned connection, bounded by watermark.
- **RebalanceCoordinator**: Manages group membership, runs sticky round-robin assignment, handles join/leave/rebalance lifecycle, and owns the `Map<Int, PartitionFetcher>` that tracks pinned connection ownership per partition.
- **MembershipHeartbeat**: Background loop maintaining liveness, detecting epoch drift, and evicting stale peers.
- **Pinned Connection**: A raw JDBC connection (not from HikariCP pool) holding a session-scoped advisory lock for the duration of a partition assignment.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A consumer can poll and process 10,000 records in under 5 seconds with committed offsets persisted correctly (no data loss, no duplicates on restart).
- **SC-002**: Adding or removing a consumer triggers rebalance and all members converge on new assignments within 2x heartbeat interval.
- **SC-003**: A crashed consumer (connection dropped) is detected and its partitions reassigned within sessionTimeoutMs + one heartbeat interval.
- **SC-004**: Consumers never observe uncommitted records — 100% of polled records have offsets at or below the safe watermark.
- **SC-005**: Offset commits are idempotent — committing the same or lower offset 1000 times results in no errors and no state regression.
- **SC-006**: Under concurrent multi-consumer operation (3+ consumers), no partition is ever assigned to more than one active consumer simultaneously (enforced by advisory locks).
- **SC-007**: All unit tests pass without Docker infrastructure; all integration tests pass against Postgres 17 Alpine via Docker Compose.

## Assumptions

- Phase 1 (admin, topic creation, consumer group creation) and Phase 2 (producer, watermark tracker) are fully implemented and functional.
- The `ConnectionManager` is implemented with both `withPooledConnection` and `acquirePinnedConnection` methods available.
- The `WatermarkTracker.safeWatermark()` method is implemented and returns correct values.
- The `Instrumentation` class exists with at minimum stub/no-op implementations for `extractTraceContext` and `recordConsumerLag`.
- Docker Compose environment is available for integration tests (Postgres 17 Alpine on port 5433).
- The Flyway migration (V1__create_metadata_tables.sql) has already created all required `pgmq_*` tables.
- Retention job implementation is explicitly out of scope for this phase — the consumer will not start retention jobs for assigned partitions in this iteration.
