# Tasks: Retention, OTel, Lifecycle & E2E Validation

**Input**: Design documents from `/specs/004-retention-otel-lifecycle/`  
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Tests**: Included — the specification explicitly defines acceptance scenarios (SC-001 through SC-008) and the plan structure includes unit, integration, and E2E test files.

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (e.g., US1, US2, US3)
- Include exact file paths in descriptions

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Add test dependencies and prepare the build for Phase 4 work

- [ ] T001 Add `opentelemetry-sdk-testing:1.38.0` to testImplementation and integrationTestImplementation in `build.gradle.kts`

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core builder extension that MUST be complete before retention job work can begin

**⚠️ CRITICAL**: Retention story tasks depend on this builder parameter being available

- [ ] T002 Add `retentionIntervalMs(ms: Long)` builder parameter (default 60000) to `JpgmqClient.Builder`, store on `JpgmqClient`, and expose for `ConsumerImpl` to read in `src/main/kotlin/io/jpgmq/JpgmqClient.kt`

**Checkpoint**: Foundation ready — user story implementation can now begin

---

## Phase 3: User Story 1 + User Story 2 — Retention Job & Inflight GC (Priority: P1) 🎯 MVP

**Goal**: Implement the partition-local retention job that deletes expired records and cleans up abandoned inflight markers. US1 (record expiry) and US2 (inflight GC) are implemented in the same `RetentionJob` class and share a single retention loop, so they are grouped together.

**Independent Test**: Configure a topic with `retention_ms = 5000`, produce records, wait for the retention interval, and verify old records are deleted. Insert a stale inflight marker with `acquired_at` older than 30 seconds, run the retention job, and verify the marker is removed.

### Implementation for US1 + US2

- [ ] T003 [US1] Create `RetentionJob` class with advisory lock election (`pg_try_advisory_lock` class=4), retention loop (`delay(intervalMs)` → `runRetention()` → `cleanupInflight()`), first-pass-after-delay behaviour, and graceful cancellation with lock release in `src/main/kotlin/io/jpgmq/retention/RetentionJob.kt`
- [ ] T004 [US1] Implement `runRetention()` in `RetentionJob`: for non-compacted topics DELETE records where `produced_at < now() - make_interval(secs => retention_seconds)`; for compacted topics DELETE only tombstones (`value IS NULL`); skip deletion when `retention_ms` is null or 0 (FR-020) in `src/main/kotlin/io/jpgmq/retention/RetentionJob.kt`
- [ ] T005 [US2] Implement `cleanupInflight()` in `RetentionJob`: unconditionally DELETE from `pgmq_inflight_offsets` WHERE `topic_name = ?` AND `partition_num = ?` AND `acquired_at < now() - interval '30 seconds'` (hardcoded threshold) in `src/main/kotlin/io/jpgmq/retention/RetentionJob.kt`
- [ ] T006 [US1] Write unit tests for `RetentionJob` — lock acquisition logic, SQL string construction for non-compacted vs compacted, `retention_ms=0`/null edge case, interval timing, connection-closed loop exit, cancellation cleanup in `src/test/kotlin/io/jpgmq/retention/RetentionJobTest.kt`
- [ ] T007 [US1] Add retention lifecycle integration to `ConsumerImpl`: add `retentionJobs: MutableMap<Int, Job>`, start `RetentionJob` on partition assignment via `onPartitionsAssigned()`, cancel retention job on partition revocation via `onPartitionsRevoked()` in `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`
- [ ] T008 [US1] Write integration test: non-compacted topic with `retention_ms = 5000` — produce records, wait for retention cycle, verify expired records are deleted in `src/integrationTest/kotlin/io/jpgmq/retention/RetentionJobIntegrationTest.kt`
- [ ] T009 [US1] Write integration test: compacted topic with `retention_ms = 5000` — produce records including tombstones, verify only tombstones are deleted (non-tombstone records remain) in `src/integrationTest/kotlin/io/jpgmq/retention/RetentionJobIntegrationTest.kt`
- [ ] T010 [US2] Write integration test: insert stale inflight marker (acquired_at > 30s ago), run retention job, verify marker is deleted; insert fresh marker (<30s), verify NOT deleted in `src/integrationTest/kotlin/io/jpgmq/retention/RetentionJobIntegrationTest.kt`
- [ ] T011 [US1] Write integration test: two consumers attempt retention on same partition — verify only one acquires the class-4 advisory lock and the second returns null in `src/integrationTest/kotlin/io/jpgmq/retention/RetentionJobIntegrationTest.kt`

- [ ] T034 [US1] Write integration test: verify retention job handles gracefully when the partition table has been dropped mid-lifecycle (no unhandled exceptions, retention loop continues for other work) in `src/integrationTest/kotlin/io/jpgmq/retention/RetentionJobIntegrationTest.kt`

**Checkpoint**: Retention job works end-to-end — expired records are cleaned up, inflight markers are garbage collected, and only one retention instance runs per partition

---

## Phase 4: User Story 3 — OpenTelemetry Metrics Emission (Priority: P2)

**Goal**: Enrich all existing OTel metrics with proper attributes (topic, group_id, partition) and rename `rebalance_total` to `rebalance.count` per LLD §10.

**Independent Test**: Configure an in-memory OTel SDK, perform produce/consume/rebalance operations, and assert that metric values are recorded with correct attributes.

### Implementation for US3

- [ ] T012 [US3] Add `topicName` parameter to `recordProducerLatency()` and `recordBatchSize()` methods; add `topicName`/`groupId`/`partitionNum` parameters to `recordPollLatency()`; rename `rebalance_total` metric to `rebalance.count` and add `topicName`/`groupId` parameters to `recordRebalance()` — all with `jpgmq.` prefixed attributes in `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt`
- [ ] T013 [P] [US3] Update `ProducerImpl` to pass `topicName` to `recordProducerLatency()` and `recordBatchSize()` calls in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [ ] T014 [P] [US3] Update `PartitionFetcher` to pass `topicName`, `groupId`, `partitionNum` to `recordPollLatency()` call in `src/main/kotlin/io/jpgmq/consumer/PartitionFetcher.kt`
- [ ] T015 [P] [US3] Update `RebalanceCoordinator` to pass `topicName`, `groupId` to renamed `recordRebalance()` call in `src/main/kotlin/io/jpgmq/rebalance/RebalanceCoordinator.kt`
- [ ] T016 [US3] Write unit tests for metric attribute correctness (verify `jpgmq.topic`, `jpgmq.group_id`, `jpgmq.partition` attributes on all metrics) and no-op safety (no exceptions with `OpenTelemetry.noop()`) in `src/test/kotlin/io/jpgmq/otel/InstrumentationTest.kt`

**Checkpoint**: All OTel metrics carry correct attributes; metric names align with LLD §10

---

## Phase 5: User Story 4 — Distributed Trace Propagation (Priority: P2)

**Goal**: Create `jpgmq.produce` and `jpgmq.consume` spans that link producer-to-consumer via `_otel_` header propagation, enabling distributed trace analysis.

**Independent Test**: Produce a message with an active OTel span, consume it, and verify the consumer span is a child of the producer span (matching trace ID).

### Implementation for US4

- [ ] T017 [US4] Add `tracer` field (`otel.getTracer("io.jpgmq", "1.0.0")`), `startProduceSpan(topicName)`, and `startConsumeSpan(parentContext, topicName, partitionNum, offset, groupId)` methods to `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt`
- [ ] T018 [US4] Wrap `produce()` and `produceBatch()` in `jpgmq.produce` span: call `startProduceSpan()`, use `span.makeCurrent()` BEFORE `injectTraceContext()` so trace ID propagates, set span attributes (topic, partition, offset), handle errors with `setStatus(ERROR)` + `recordException()`, end span in finally block in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [ ] T019 [US4] Create `jpgmq.consume` child span per record in `fetch()`: use the already-extracted `parentContext` (currently discarded at line ~76) to call `startConsumeSpan()`, set attributes (topic, partition, offset, group_id), end span after `ConsumerRecord` construction and before return in `src/main/kotlin/io/jpgmq/consumer/PartitionFetcher.kt`
- [ ] T020 [US4] Add span-related unit tests to `InstrumentationTest`: verify `startProduceSpan()` creates span with correct name and attributes, verify `startConsumeSpan()` creates child of parent context, verify no-op tracer produces no-op spans in `src/test/kotlin/io/jpgmq/otel/InstrumentationTest.kt`
- [ ] T021 [US4] Write OTel integration test: produce with active span → consume → verify `jpgmq.consume` span is child of `jpgmq.produce` span (same trace ID, parent-child relationship), verify `_otel_` headers stripped from `ConsumerRecord`, verify metrics recorded with real DB in `src/integrationTest/kotlin/io/jpgmq/otel/OTelIntegrationTest.kt`

**Checkpoint**: Distributed traces connect producer and consumer spans; `_otel_` headers are internal transport only

---

## Phase 6: User Story 5 — Graceful Shutdown & Resource Lifecycle (Priority: P2)

**Goal**: Harden `ConsumerImpl.close()` ordering, verify `BatchAccumulator.close()` semantics, and ensure `JpgmqClient.close()` cancels scope and closes pool without resource leaks.

**Independent Test**: Start a consumer with assigned partitions, call `close()`, and verify all advisory locks are released, retention jobs are stopped, heartbeat ceases, and the pinned connection is closed.

### Implementation for US5

- [ ] T022 [US5] Harden `ConsumerImpl.close()` shutdown ordering: (1) cancel heartbeat, (2) cancel all retention job coroutines and clear retentionJobs map, (3) call `coordinator.leave()` — ensuring retention cancellation happens BEFORE leave() closes pinned connections in `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`
- [ ] T023 [US5] Verify `JpgmqClient.close()` cancels internal `CoroutineScope` and closes HikariCP connection pool; add error handling for partial-close scenarios in `src/main/kotlin/io/jpgmq/JpgmqClient.kt`
- [ ] T024 [US5] Write integration test: start consumer with assigned partitions, call `close()`, verify membership row deleted, advisory locks released (query `pg_locks`), retention jobs stopped, connection closed in `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt`
- [ ] T035 [US5] Write test for `BatchAccumulator.close()` semantics (US5 AS2): verify remaining buffered records are flushed before `close()` returns, and subsequent `send()` throws `ClosedSendChannelException` in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`
- [ ] T036 [US5] Harden connection-drop handling in `ConsumerImpl.poll()` (US5 AS4): replace the catch-and-skip stub at `ConsumerImpl.kt:~48` with logic that marks the coordinator for rejoin (e.g., set status to trigger rebalance on next heartbeat/poll cycle), ensuring the consumer re-enters the group after a pinned connection failure in `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`
- [ ] T037 [US5] Write integration test for connection-drop recovery (US5 AS4): simulate pinned connection failure during fetch, verify consumer triggers rejoin and rebalance rather than silently skipping the partition in `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt`

**Checkpoint**: Graceful shutdown releases all resources in correct order; no advisory lock leaks; connection-drop triggers rejoin

---

## Phase 7: User Story 6 — End-to-End Validation (Priority: P3)

**Goal**: Full-system validation across all Phase 1–4 capabilities: producer-consumer ordering, compaction, rebalance recovery, and distributed trace linkage.

**Independent Test**: Produce 1000 records across partitions, consume all with 2 consumers, verify count and per-partition ordering.

### Implementation for US6

- [ ] T025 [P] [US6] Create `ProducerConsumerE2ETest`: produce 1000 records to a 4-partition topic, consume with a 2-consumer group, verify all 1000 consumed exactly once with per-partition offset ordering preserved in `src/integrationTest/kotlin/io/jpgmq/e2e/ProducerConsumerE2ETest.kt`
- [ ] T026 [P] [US6] Create `CompactionE2ETest`: produce multiple versions of same keys to compacted topic, verify consumer sees only latest version per key; produce tombstones, run retention, verify tombstones removed after retention window in `src/integrationTest/kotlin/io/jpgmq/e2e/CompactionE2ETest.kt`
- [ ] T027 [P] [US6] Create `RebalanceE2ETest`: start 3 consumers in a group with a 6-partition topic, kill one consumer mid-consumption, verify rebalance completes and remaining 2 consumers receive all 6 partitions in `src/integrationTest/kotlin/io/jpgmq/e2e/RebalanceE2ETest.kt`
- [ ] T028 [P] [US6] Create `DistributedTracingE2ETest`: produce records with in-memory OTel SDK, consume them, verify each consumer span's trace ID matches the producer span's trace ID and parent-child relationship holds in `src/integrationTest/kotlin/io/jpgmq/e2e/DistributedTracingE2ETest.kt`

**Checkpoint**: All E2E tests pass — the complete system (produce → consume → retention → rebalance → tracing) works end-to-end

---

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Final validation, documentation updates, and checklist verification

- [ ] T029 Run `./gradlew test` and fix any unit test failures
- [ ] T030 Run `./gradlew integrationTest` and fix any integration/E2E test failures
- [ ] T031 [P] Verify constitution compliance: review all 17 principles from plan.md against implemented code — confirm no violations
- [ ] T032 [P] Update `specs/004-retention-otel-lifecycle/quickstart.md` verification checklist with Phase 4 completion status
- [ ] T033 Validate success criteria SC-001 through SC-008 from spec.md against actual test results and update spec with PASS/FAIL status

---

## Dependencies & Execution Order

### Phase Dependencies

- **Setup (Phase 1)**: No dependencies — can start immediately
- **Foundational (Phase 2)**: Depends on Setup (T001) — BLOCKS retention work
- **US1+US2 Retention (Phase 3)**: Depends on Foundational (T002) — MVP target
- **US3 Metrics (Phase 4)**: Depends on Setup (T001) — independent of US1/US2
- **US4 Tracing (Phase 5)**: Depends on US3 (T012 modifies Instrumentation.kt first, then T017 adds tracer) — sequential with US3
- **US5 Lifecycle (Phase 6)**: Depends on US1/US2 (T007 adds retentionJobs to ConsumerImpl; T022 hardens close ordering; T036 hardens connection-drop handling)
- **US6 E2E (Phase 7)**: Depends on ALL previous stories (composite validation)
- **Polish (Phase 8)**: Depends on all implementation complete

### User Story Dependencies

- **US1+US2 (P1)**: Can start after Foundational (Phase 2) — no dependencies on other stories
- **US3 (P2)**: Can start after Setup (Phase 1) — independent of US1/US2 but modifies shared `Instrumentation.kt`
- **US4 (P2)**: Must follow US3 — both modify `Instrumentation.kt`, `ProducerImpl.kt`, and `PartitionFetcher.kt`
- **US5 (P2)**: Must follow US1/US2 — close() ordering depends on retention lifecycle in ConsumerImpl
- **US6 (P3)**: Must follow ALL other stories — end-to-end validation of combined capabilities

### Within Each User Story

- Implementation before integration tests
- Unit tests alongside implementation
- Core logic before caller-site wiring
- All tasks must pass before moving to next priority

### Parallel Opportunities

- T013, T014, T015 (US3 caller-site updates) can run in parallel — different files
- T025, T026, T027, T028 (US6 E2E tests) can run in parallel — independent test files
- T031, T032 (Polish tasks) can run in parallel — independent concerns
- US1/US2 and US3 can potentially run in parallel (different files) but US3 modifies Instrumentation.kt which US4 later extends — coordinate carefully

---

## Parallel Example: US3 Caller-Site Updates

```
# After T012 (Instrumentation method signatures updated), launch these in parallel:
Task T013: "Update ProducerImpl metric calls with topicName in src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt"
Task T014: "Update PartitionFetcher metric calls in src/main/kotlin/io/jpgmq/consumer/PartitionFetcher.kt"
Task T015: "Update RebalanceCoordinator metric call in src/main/kotlin/io/jpgmq/rebalance/RebalanceCoordinator.kt"
```

## Parallel Example: US6 E2E Tests

```
# All E2E tests can be written in parallel (independent files, same infrastructure):
Task T025: "ProducerConsumerE2ETest in src/integrationTest/kotlin/io/jpgmq/e2e/"
Task T026: "CompactionE2ETest in src/integrationTest/kotlin/io/jpgmq/e2e/"
Task T027: "RebalanceE2ETest in src/integrationTest/kotlin/io/jpgmq/e2e/"
Task T028: "DistributedTracingE2ETest in src/integrationTest/kotlin/io/jpgmq/e2e/"
```

---

## Implementation Strategy

### MVP First (US1 + US2 Only)

1. Complete Phase 1: Setup (T001)
2. Complete Phase 2: Foundational (T002)
3. Complete Phase 3: US1+US2 Retention (T003–T011)
4. **STOP and VALIDATE**: Run `./gradlew test integrationTest` — retention works independently
5. Retention is the minimum viable increment for production data hygiene

### Incremental Delivery

1. Setup + Foundational → Build ready
2. Add US1+US2 → Retention works → **MVP!**
3. Add US3 → Metrics have attributes → Observable
4. Add US4 → Traces propagate → Debuggable
5. Add US5 → Lifecycle hardened → Production-safe
6. Add US6 → E2E validated → Confidence
7. Polish → Documentation updated → Complete

### Sequential Implementation Path

Since most stories modify shared files (`Instrumentation.kt`, `ProducerImpl.kt`, `ConsumerImpl.kt`, `PartitionFetcher.kt`), the recommended path is sequential in priority order:

1. US1+US2 (P1) → Retention & GC
2. US3 (P2) → Metric attributes
3. US4 (P2) → Span wrapping (builds on US3's Instrumentation changes)
4. US5 (P2) → Close() hardening (builds on US1/US2's ConsumerImpl changes)
5. US6 (P3) → E2E tests (validates everything)
6. Polish → Final checks

---

## Notes

- [P] tasks = different files, no dependencies
- [Story] label maps task to specific user story for traceability
- US1 and US2 are grouped because they share `RetentionJob.kt` and the retention loop
- US3 → US4 is strictly ordered: both modify `Instrumentation.kt`, `ProducerImpl.kt`, `PartitionFetcher.kt`
- The RETENTION advisory lock class constant (4) and `retentionKey()` helper already exist in `AdvisoryLocks.kt`
- No new Flyway migrations — all metadata tables exist from V1/V2
- `_otel_` header stripping is already implemented in `PartitionFetcher` — US4 adds span creation using the extracted context
- `recordConsumerLag()` already carries correct attributes (`topicName`, `groupId`, `partitionNum`) — T012 only enriches metrics that currently lack attributes
- `BatchAccumulator.close()` semantics already implemented per plan — T035 adds explicit test coverage for US5 AS2
- Connection-drop handling in `ConsumerImpl.poll()` is currently a catch-and-skip stub — T036 implements proper rejoin per US5 AS4
- Docker Compose Postgres 17 Alpine on port 5433 required for all integration/E2E tests
