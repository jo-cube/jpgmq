# Tasks: Consumer Polling & Rebalance

**Input**: Design documents from `/specs/003-consumer-rebalance/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Tests**: Included (explicitly requested). Unit tests use JUnit 5 + MockK. Integration tests use Docker Compose Postgres 17 Alpine.

**Organization**: Tasks grouped by user story. Implementation follows bottom-up dependency order (leaf components first).

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies on incomplete tasks)
- **[Story]**: Which user story (US1–US8) this task belongs to

## Path Conventions

- Source: `src/main/kotlin/io/jpgmq/`
- Unit tests: `src/test/kotlin/io/jpgmq/`
- Integration tests: `src/integrationTest/kotlin/io/jpgmq/`

---

## Phase 1: Setup (Data Models, Interfaces, Pure Logic)

**Purpose**: All pure-logic components with zero database or infrastructure dependencies. Unit-testable in isolation.

- [X] T001 [P] Create `ConsumerConfig` data class with validation in `src/main/kotlin/io/jpgmq/consumer/ConsumerConfig.kt`
- [X] T002 [P] Create `ConsumerRecord` data class with `equals`/`hashCode` for `ByteArray` fields in `src/main/kotlin/io/jpgmq/consumer/ConsumerRecord.kt`
- [X] T003 [P] Create `MemberStatus` enum (JOINING, STABLE, LEAVING) in `src/main/kotlin/io/jpgmq/rebalance/MemberStatus.kt`
- [X] T004 [P] Implement `StickyRoundRobin` object with pure `assign()` function in `src/main/kotlin/io/jpgmq/rebalance/StickyRoundRobin.kt`
- [X] T005 [P] Create `Consumer` interface (poll, commit, commitAll, lag, assignedPartitions) in `src/main/kotlin/io/jpgmq/consumer/Consumer.kt`

---

## Phase 2: Foundational (Leaf DB Components)

**Purpose**: Stateful components that all user stories depend on. Each uses existing Phase 1/2 infrastructure (ConnectionManager, WatermarkTracker, HeaderCodec, AdvisoryLocks).

**CRITICAL**: No user story work can begin until this phase is complete.

- [X] T006 Implement `OffsetStore` (getCommitted, commit, commitAll with monotonic guard) in `src/main/kotlin/io/jpgmq/consumer/OffsetStore.kt`
- [X] T007 Implement `PartitionFetcher` (raw JDBC fetch on pinned connection, committed_offset lower bound, watermark upper bound, OTel extraction, `_otel_` header stripping) in `src/main/kotlin/io/jpgmq/consumer/PartitionFetcher.kt`
- [X] T008 [P] Add consumer metrics to existing `Instrumentation` class (recordConsumerLag, recordPollLatency, recordRebalance) in `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt`
- [X] T009 Add `CoroutineScope` parameter to `JpgmqClient` constructor and Builder, update `close()` to cancel scope in `src/main/kotlin/io/jpgmq/JpgmqClient.kt`

**Checkpoint**: Leaf components ready — consumer orchestration can now be built on top.

---

## Phase 3: User Story 1 — Single Consumer Polls and Commits (Priority: P1) MVP

**Goal**: A consumer joins a group, polls records, commits offsets, and resumes from the committed position on restart.

**Independent Test**: Produce records → poll → commit → recreate consumer → verify resume from committed offset.

### Implementation for User Story 1

- [X] T010 [US1] Implement `RebalanceCoordinator` — constructor, `join()` (INSERT membership, read rebalance_delay_ms, delay, runRebalance), `leave()` (release locks, DELETE membership, final rebalance) in `src/main/kotlin/io/jpgmq/rebalance/RebalanceCoordinator.kt`
- [X] T011 [US1] Implement `RebalanceCoordinator.runRebalance()` — acquire blocking advisory lock (class=3), fetch active members, fetch current assignments, call StickyRoundRobin.assign(), write assignments atomically (DELETE+INSERT), set members stable, release lock in `src/main/kotlin/io/jpgmq/rebalance/RebalanceCoordinator.kt`
- [X] T012 [US1] Implement `RebalanceCoordinator.applyNewAssignment()` — read own assignments from DB, release revoked partition locks (close pinned connections), acquire new partition locks (pg_try_advisory_lock class=2), create/destroy PartitionFetchers in `src/main/kotlin/io/jpgmq/rebalance/RebalanceCoordinator.kt`
- [X] T013 [US1] Implement `MembershipHeartbeat.start()` — coroutine loop: update heartbeat_at, check epoch (applyNewAssignment if changed), check+delete stale members (excluding self), trigger runRebalance if stale found in `src/main/kotlin/io/jpgmq/rebalance/MembershipHeartbeat.kt`
- [X] T014 [US1] Implement `ConsumerImpl` — constructor validation (group exists, topic matches), generate memberId, create RebalanceCoordinator, call join(), start heartbeat, implement poll() (status gate + time-bounded loop with 100ms delay), commit(), commitAll(), close() (cancel heartbeat → stop fetchers → close pinned conns → delete membership → final rebalance) in `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`
- [X] T015 [US1] Implement `JpgmqClient.consumer()` suspend factory method — create ConsumerImpl, call coordinator.join(), return ready Consumer in `src/main/kotlin/io/jpgmq/JpgmqClient.kt`

### Tests for User Story 1

- [X] T016 [P] [US1] Unit test `StickyRoundRobinTest` — verify: single member gets all, balanced distribution, sticky retention on member leave, empty members throws, new member gets freed partitions, more members than partitions assigns zero to extras in `src/test/kotlin/io/jpgmq/rebalance/StickyRoundRobinTest.kt`
- [X] T017 [P] [US1] Unit test `OffsetStoreTest` — verify: getCommitted returns value, commit advances offset, commit with lower offset is no-op, missing row throws IllegalStateException in `src/test/kotlin/io/jpgmq/consumer/OffsetStoreTest.kt`
- [X] T018 [US1] Integration test `ConsumerIntegrationTest` — scenarios: poll returns records from earliest, resume from committed offset after recreate, poll timeout returns empty, latest group skips existing records in `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt`

**Checkpoint**: Single consumer poll-commit-resume loop fully functional and tested.

---

## Phase 4: User Story 2 — Watermark-Safe Polling (Priority: P1)

**Goal**: Consumers never read past the inflight watermark boundary (uncommitted producer records invisible).

**Independent Test**: Register an inflight offset via producer, poll from consumer, verify records beyond inflight are not returned.

### Tests for User Story 2

- [X] T019 [US2] Integration test in `ConsumerIntegrationTest` — add scenarios: inflight offset at 5 blocks reads beyond 4, inflight at 3 with records 1–10 returns only 1–2, no inflight allows reading all records in `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt`

**Checkpoint**: Watermark safety verified — consumers never observe uncommitted producer writes.

---

## Phase 5: User Story 3 — Multi-Consumer Rebalance and Partition Assignment (Priority: P1)

**Goal**: Multiple consumers share partitions via sticky round-robin. Join/leave triggers redistribution with minimal reassignment.

**Independent Test**: Start 2 consumers for 4-partition topic → verify 2 each. Add 3rd → verify redistribution. Remove one → verify reassignment.

### Tests for User Story 3

- [X] T020 [US3] Integration test `RebalanceCoordinatorIntegrationTest` — scenarios: 2 consumers get 2 partitions each (no overlap), 3rd consumer triggers redistribution (sticky: existing kept), graceful leave redistributes to remaining, joining consumer returns empty from poll() until stable, sole consumer leaves → assignments cleared (no partitions assigned to anyone) in `src/integrationTest/kotlin/io/jpgmq/rebalance/RebalanceCoordinatorIntegrationTest.kt`
- [X] T021 [US3] Integration test in `RebalanceCoordinatorIntegrationTest` — verify: rebalance advisory lock serializes concurrent rebalance attempts, partition advisory locks prevent double-assignment in `src/integrationTest/kotlin/io/jpgmq/rebalance/RebalanceCoordinatorIntegrationTest.kt`

**Checkpoint**: Multi-consumer horizontal scaling verified — partitions balance correctly.

---

## Phase 6: User Story 4 — Heartbeat and Stale Member Detection (Priority: P2)

**Goal**: Crashed consumers (no heartbeat) are detected, removed, and their partitions reassigned.

**Independent Test**: Start 2 consumers, kill one's connection, wait sessionTimeout + heartbeat interval, verify survivor acquires all partitions.

### Tests for User Story 4

- [X] T022 [US4] Integration test in `RebalanceCoordinatorIntegrationTest` — scenarios: member with expired heartbeat is deleted by active member, stale member's partitions are reassigned, member within timeout is NOT removed, stale-member DELETE never self-evicts in `src/integrationTest/kotlin/io/jpgmq/rebalance/RebalanceCoordinatorIntegrationTest.kt`

**Checkpoint**: Crash recovery verified — stale consumers evicted within timeout.

---

## Phase 7: User Story 5 — Epoch-Based Assignment Propagation (Priority: P2)

**Goal**: All group members converge on new assignments within one heartbeat interval via epoch polling.

**Independent Test**: Trigger rebalance from consumer A, verify consumer B detects epoch change and applies new assignments on next heartbeat.

### Tests for User Story 5

- [X] T023 [US5] Integration test in `RebalanceCoordinatorIntegrationTest` — scenarios: non-coordinator detects epoch > local and re-applies assignments, member missing multiple epochs applies latest directly, lock release and acquisition on epoch-driven reassignment in `src/integrationTest/kotlin/io/jpgmq/rebalance/RebalanceCoordinatorIntegrationTest.kt`

**Checkpoint**: Epoch convergence verified — all members align within one heartbeat cycle.

---

## Phase 8: User Story 6 — Offset Commit Monotonicity (Priority: P2)

**Goal**: Committing an offset <= the currently committed offset is a silent no-op. Offsets only advance forward.

**Independent Test**: Commit offset 10, commit offset 5, read committed, verify still 10.

### Tests for User Story 6

- [X] T024 [US6] Integration test in `ConsumerIntegrationTest` — scenarios: commit offset 5 after committed=10 is no-op, commit equal offset is no-op, commit higher offset advances, commit 1000x with same offset produces no errors in `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt`

**Checkpoint**: Monotonicity guarantee verified — no accidental offset regression.

---

## Phase 9: User Story 7 — Partition Lock Lifecycle with Pinned Connections (Priority: P2)

**Goal**: Partition ownership is enforced by session-scoped advisory locks on pinned connections. Connection close releases the lock.

**Independent Test**: Assign partition, verify lock held, close connection, verify lock released and another consumer can acquire it.

### Tests for User Story 7

- [X] T025 [US7] Integration test in `RebalanceCoordinatorIntegrationTest` — scenarios: consumer A holds lock → consumer B cannot acquire same partition, close pinned connection → lock released → consumer B acquires, rebalance revocation closes pinned connection and releases lock in `src/integrationTest/kotlin/io/jpgmq/rebalance/RebalanceCoordinatorIntegrationTest.kt`

**Checkpoint**: Exclusive partition ownership verified — advisory locks enforce single-owner invariant.

---

## Phase 10: User Story 8 — Lag Reporting and Assigned Partitions (Priority: P3)

**Goal**: Consumers expose per-partition lag (watermark - committed_offset) and current partition set for observability.

**Independent Test**: Produce records, poll subset, verify lag() returns expected gap. Verify assignedPartitions() matches rebalance result.

### Implementation for User Story 8

- [ ] T026 [US8] Implement `Consumer.lag()` in ConsumerImpl — compute safeWatermark - committed_offset per assigned partition, return empty map if status != STABLE in `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`
- [ ] T027 [US8] Implement `Consumer.assignedPartitions()` in ConsumerImpl — delegate to coordinator.assignedPartitions, return empty set if status == JOINING in `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`

### Tests for User Story 8

- [ ] T028 [US8] Integration test in `ConsumerIntegrationTest` — scenarios: lag returns watermark minus committed per partition, assignedPartitions returns correct set, both return empty during JOINING state in `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt`

**Checkpoint**: Observability APIs verified — lag and partition visibility working.

---

## Phase 11: Polish & Cross-Cutting Concerns

**Purpose**: End-to-end validation, cross-story verification, and final quality checks.

- [ ] T029 [P] E2E test `ProducerConsumerE2ETest` — produce N records across partitions → single consumer polls all → verify order within each partition → verify total count → commit all → recreate consumer → verify no re-delivery in `src/integrationTest/kotlin/io/jpgmq/e2e/ProducerConsumerE2ETest.kt`
- [ ] T030 [P] E2E test `RebalanceE2ETest` — multi-consumer: 3 consumers on 4-partition topic, verify all partitions covered, crash one (close pinned connection), verify reassignment within sessionTimeout + heartbeat, verify epoch convergence across all survivors, all members crash simultaneously → first restart resumes from last committed offset in `src/integrationTest/kotlin/io/jpgmq/e2e/RebalanceE2ETest.kt`
- [ ] T031 E2E test `ProducerConsumerE2ETest` — performance: poll and commit 10,000 records under 5 seconds (SC-001 verification) in `src/integrationTest/kotlin/io/jpgmq/e2e/ProducerConsumerE2ETest.kt`
- [ ] T032 Verify all unit tests pass without Docker: `./gradlew test`
- [ ] T033 Verify all integration tests pass with Docker Compose: `./gradlew integrationTest`

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies — can start immediately. All tasks are parallel.
- **Foundational (Phase 2)**: Depends on Phase 1 (ConsumerRecord needed by PartitionFetcher). T006 and T007 are sequential (T007 depends on T006 for OffsetStore). T008 and T009 are independent.
- **US1 (Phase 3)**: Depends on ALL of Phase 2. T010→T011→T012 are sequential (RebalanceCoordinator methods). T013 depends on T010. T014 depends on T010+T011+T012+T013. T015 depends on T014. Tests (T016–T018) depend on implementation.
- **US2 (Phase 4)**: Depends on US1 (needs working consumer to test).
- **US3 (Phase 5)**: Depends on US1 (needs working multi-consumer infrastructure).
- **US4 (Phase 6)**: Depends on US3 (needs multi-consumer + heartbeat).
- **US5 (Phase 7)**: Depends on US4 (needs heartbeat epoch checking).
- **US6 (Phase 8)**: Depends on US1 only (tests OffsetStore behavior via consumer).
- **US7 (Phase 9)**: Depends on US3 (needs multi-consumer for lock contention).
- **US8 (Phase 10)**: Depends on US1 (needs working consumer). Can run parallel with US4–US7.
- **Polish (Phase 11)**: Depends on ALL user stories being complete.

### User Story Dependencies

```
Phase 1 (Setup)
    └── Phase 2 (Foundational)
            └── Phase 3 (US1: Core poll-commit) ─── MVP CHECKPOINT
                    ├── Phase 4 (US2: Watermark-safe)
                    ├── Phase 5 (US3: Multi-consumer rebalance)
                    │       ├── Phase 6 (US4: Heartbeat + stale)
                    │       │       └── Phase 7 (US5: Epoch propagation)
                    │       └── Phase 9 (US7: Pinned connections)
                    ├── Phase 8 (US6: Monotonicity)
                    └── Phase 10 (US8: Lag reporting)
                            └── Phase 11 (Polish + E2E)
```

### Parallel Opportunities

- **Phase 1**: ALL tasks (T001–T005) are parallel — different files, zero dependencies.
- **Phase 2**: T008 and T009 can run parallel with each other (different files). T006 must precede T007.
- **Phase 3**: T016 and T017 (unit tests) can run parallel once their implementations exist.
- **Phases 4, 6, 8, 10**: Can run in parallel after US1/US3 complete (different test scenarios, different files).
- **Phase 11**: T029 and T030 are parallel (different E2E test files).

---

## Parallel Example: Phase 1 (All Setup Tasks)

```bash
# All five data model/interface tasks in parallel:
Task: "Create ConsumerConfig in src/main/kotlin/io/jpgmq/consumer/ConsumerConfig.kt"
Task: "Create ConsumerRecord in src/main/kotlin/io/jpgmq/consumer/ConsumerRecord.kt"
Task: "Create MemberStatus in src/main/kotlin/io/jpgmq/rebalance/MemberStatus.kt"
Task: "Implement StickyRoundRobin in src/main/kotlin/io/jpgmq/rebalance/StickyRoundRobin.kt"
Task: "Create Consumer interface in src/main/kotlin/io/jpgmq/consumer/Consumer.kt"
```

## Parallel Example: Unit Tests (After Phase 3 Implementation)

```bash
# Both unit test files in parallel:
Task: "StickyRoundRobinTest in src/test/kotlin/io/jpgmq/rebalance/StickyRoundRobinTest.kt"
Task: "OffsetStoreTest in src/test/kotlin/io/jpgmq/consumer/OffsetStoreTest.kt"
```

---

## Implementation Strategy

### MVP First (User Story 1 Only)

1. Complete Phase 1: Setup (pure data models + interfaces)
2. Complete Phase 2: Foundational (OffsetStore + PartitionFetcher + Instrumentation)
3. Complete Phase 3: US1 (RebalanceCoordinator + MembershipHeartbeat + ConsumerImpl + tests)
4. **STOP and VALIDATE**: Single consumer can poll, commit, and resume from committed offset
5. Run `./gradlew test` (unit) + `./gradlew integrationTest` (integration with Docker)

### Incremental Delivery

1. Setup + Foundational → leaf components ready
2. Add US1 → single consumer functional → **MVP!**
3. Add US2 → watermark safety verified
4. Add US3 → horizontal scaling works
5. Add US4+US5 → crash recovery + epoch convergence
6. Add US6+US7 → safety invariants verified
7. Add US8 → observability complete
8. Polish: E2E tests confirm full system behavior

### Critical Implementation Notes

- **RebalanceCoordinator is the largest single file** (~300 lines). It implements join(), runRebalance(), applyNewAssignment(), and leave(). Consider implementing T010→T011→T012 as a single focused session.
- **MembershipHeartbeat** (T013) is a coroutine loop with three responsibilities per iteration. Keep each step as a separate private method for testability.
- **ConsumerImpl** (T014) is orchestration glue — it delegates to OffsetStore, PartitionFetcher map, and RebalanceCoordinator. Keep it thin.
- **Advisory lock class constants**: class=3 for rebalance serialization, class=2 for partition ownership. Use existing `AdvisoryLocks` utility methods.
- **Pinned connections**: Use `connectionManager.acquirePinnedConnection()` — these bypass HikariCP. Never call `.close()` until partition is revoked.
- **All timestamps use server-side `now()`** — no `System.currentTimeMillis()` in stale detection queries.

---

## Notes

- [P] tasks = different files, no dependencies on incomplete tasks in same phase
- [Story] label maps to spec.md user stories (US1=P1 core, US2=P1 watermark, US3=P1 rebalance, US4–US7=P2 safety/lifecycle, US8=P3 observability)
- Integration tests require Docker Compose: `./scripts/test-up.sh` before running
- Each integration test creates topics with UUID suffix to avoid state bleed between tests
- Unit tests (StickyRoundRobinTest, OffsetStoreTest) use MockK and require NO Docker infrastructure
