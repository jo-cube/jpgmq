# Tasks: Producer Write Path & Safe-Read Watermark

**Input**: Design documents from `/specs/002-producer-watermark/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Tests**: Included (explicitly requested: producer integration tests, watermark integration tests, unit tests for batching semantics)

**Organization**: Tasks are grouped by user story to enable independent implementation and testing of each story.

## Format: `[ID] [P?] [Story] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (e.g., US1, US2, US3)
- Include exact file paths in descriptions

---

## Phase 1: Setup (Shared Infrastructure)

**Purpose**: Phase 1 (foundation & admin) is already complete. No new setup tasks needed.

**Status**: COMPLETE (TopicAdmin, ConnectionManager, Naming, PartitionSelector, AdvisoryLocks, Flyway migrations all exist)

---

## Phase 2: Foundational (Blocking Prerequisites)

**Purpose**: Core data classes, internal utilities, and OTel instrumentation that ALL user stories depend on

**CRITICAL**: No user story work can begin until this phase is complete

- [x] T001 [P] Create ProducerRecord data class with _otel_ header validation in `src/main/kotlin/io/jpgmq/producer/ProducerRecord.kt`
- [x] T002 [P] Create RecordAddress data class in `src/main/kotlin/io/jpgmq/producer/RecordAddress.kt`
- [x] T003 [P] Create HeaderCodec internal object (toJson/fromJson with escaping) in `src/main/kotlin/io/jpgmq/internal/HeaderCodec.kt`
- [x] T004 [P] Create Instrumentation class (OTel metrics: latency_ms histogram, batch_size histogram, trace context inject/extract) in `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt`
- [x] T005 [P] Create Producer interface (produce + produceBatch suspend functions) in `src/main/kotlin/io/jpgmq/producer/Producer.kt`
- [x] T006 [P] Unit test for HeaderCodec (JSON round-trip, empty map → null, null → emptyMap, escaping quotes/backslashes/control chars) in `src/test/kotlin/io/jpgmq/internal/HeaderCodecTest.kt`
- [x] T007 [P] Unit test for ProducerRecord _otel_ validation (IllegalArgumentException on _otel_ prefix, valid headers pass, equals/hashCode for ByteArray) in `src/test/kotlin/io/jpgmq/producer/ProducerRecordTest.kt`

**Checkpoint**: All data classes, interfaces, and internal utilities ready. User story implementation can begin.

---

## Phase 3: User Story 1 — Single Record Production (Priority: P1) MVP

**Goal**: Produce a single message to a topic and receive confirmation of where it was stored (partition and offset).

**Independent Test**: Produce a single record to a pre-created topic and verify the returned partition/offset matches a direct database query.

### Implementation for User Story 1

- [x] T008 [US1] Implement ProducerImpl single-record produce path (resolveTopicConfig → nextval outside tx → inflight INSERT auto-commit → BEGIN → INSERT record → DELETE inflight → COMMIT → restore autoCommit) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T009 [US1] Implement topic config resolution with ConcurrentHashMap cache (query pgmq_topics, cache TopicConfig, throw IllegalStateException for missing topics) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T010 [US1] Wire producer() factory method into JpgmqClient builder (pass ConnectionManager, Instrumentation, CoroutineScope) in `src/main/kotlin/io/jpgmq/JpgmqClient.kt`

### Integration Tests for User Story 1

- [x] T011 [US1] Integration test: produce single record with non-null key, verify RecordAddress returned, verify record exists in correct partition table via direct SQL in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T012 [US1] Integration test: produce with null key routes to random partition, verify record stored in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T013 [US1] Integration test: produce tombstone (null value) stores record with NULL value column in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T014 [US1] Integration test: produce to non-existent topic throws IllegalStateException without side effects in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T015 [US1] Integration test: topic config cached — multiple produces result in single config DB query (verify via query count or mock) in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`

**Checkpoint**: Single record production fully functional and tested independently.

---

## Phase 4: User Story 2 — Atomic Batch Production (Priority: P1)

**Goal**: Produce multiple records as a single atomic batch — all commit together or fail together.

**Independent Test**: Produce a batch of records and verify all-or-nothing persistence via direct database inspection.

**Status**: COMPLETE

### Implementation for User Story 2

- [x] T016 [US2] Implement produceBatch path in ProducerImpl (group records by partition, acquire nextval per record outside tx, register one inflight per partition at MIN offset, single transaction for all INSERTs + inflight DELETEs) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T017 [US2] Handle empty batch edge case (return emptyList immediately without DB ops) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`

### Integration Tests for User Story 2

- [x] T018 [US2] Integration test: produceBatch of 100 records with various keys, verify all 100 persisted atomically across partitions (validates SC-002 scale) in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T019 [US2] Integration test: batch rollback scenario — simulate failure mid-transaction (e.g., invalid SQL injection), verify zero records visible in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T020 [US2] Integration test: empty batch returns empty list without DB interaction in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T021 [US2] Integration test: batch with all records routed to same partition registers single inflight entry at MIN offset in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`

**Checkpoint**: Atomic batch production fully functional and tested independently.

---

## Phase 5: User Story 3 — Inflight Watermark Visibility Safety (Priority: P1)

**Goal**: Consumers never read records whose producing transaction has not yet committed. WatermarkTracker computes the safe-read boundary.

**Independent Test**: Produce a record in a long-running transaction and verify the watermark computation excludes uncommitted offsets.

**Status**: COMPLETE

### Implementation for User Story 3

- [x] T022 [US3] Implement WatermarkTracker.safeWatermark() (single SQL query with COALESCE: MIN(inflight) - 1 OR sequence last_value adjusted for `is_called`) in `src/main/kotlin/io/jpgmq/watermark/WatermarkTracker.kt`

### Integration Tests for User Story 3

- [x] T023 [US3] Integration test: two-connection cross-session visibility — hold uncommitted produce on conn1, query watermark on conn2, verify watermark < inflight offset in `src/integrationTest/kotlin/io/jpgmq/watermark/WatermarkTrackerIntegrationTest.kt`
- [x] T024 [US3] Integration test: after producer commits, inflight deleted and watermark advances to cover the new offset in `src/integrationTest/kotlin/io/jpgmq/watermark/WatermarkTrackerIntegrationTest.kt`
- [x] T025 [US3] Integration test: on rollback, stale inflight marker persists and blocks watermark advancement in `src/integrationTest/kotlin/io/jpgmq/watermark/WatermarkTrackerIntegrationTest.kt`
- [x] T026 [US3] Integration test: no inflight offsets — watermark equals sequence last_value when used, or last_value - 1 when unused, in `src/integrationTest/kotlin/io/jpgmq/watermark/WatermarkTrackerIntegrationTest.kt`
- [x] T027 [US3] Integration test: concurrent producers to same partition — verify non-overlapping offsets returned to each producer AND watermark reflects lowest uncommitted offset across both (validates SC-009) in `src/integrationTest/kotlin/io/jpgmq/watermark/WatermarkTrackerIntegrationTest.kt`

**Checkpoint**: Watermark safety invariant proven via cross-session integration tests.

---

## Phase 6: User Story 4 — Compaction on Produce (Priority: P2)

**Goal**: For compacted topics, producing a new record with a given key atomically removes all prior records with the same key in the same partition.

**Independent Test**: Produce multiple records with the same key to a compacted topic and verify only the latest record remains.

**Status**: COMPLETE — All 3 compaction integration tests pass. Inline compaction logic implemented in Phase 3 (T008/T009).

### Implementation for User Story 4

- [x] T028 [US4] Implement inline compaction in ProducerImpl produce path (DELETE WHERE key = ? AND offset < ? inside produce transaction, only when topicConfig.compacted = true) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T029 [US4] Implement compaction for produceBatch (same-key DELETE per partition inside batch transaction) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`

### Integration Tests for User Story 4

- [x] T030 [US4] Integration test: compacted topic — produce 3 records with same key, produce 4th, verify only offset 4 remains in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T031 [US4] Integration test: compacted topic tombstone — produce records with key "B", then tombstone with key "B", verify prior records deleted and tombstone persisted in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T032 [US4] Integration test: non-compacted topic — produce duplicate keys, verify all records retained (no compaction) in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`

**Checkpoint**: Inline compaction proven correct for both single and batch produce.

---

## Phase 7: User Story 5 — Asynchronous Batch Accumulation (Priority: P2)

**Goal**: A coroutine-based accumulator buffers records and flushes them in batches based on size or time thresholds.

**Independent Test**: Send records through an accumulator, verify batch boundaries, and test graceful shutdown semantics.

**Status**: COMPLETE — All 6 unit tests pass. BatchAccumulator implements Channel UNLIMITED + withTimeoutOrNull drain loop.

### Implementation for User Story 5

- [x] T033 [US5] Implement BatchAccumulator (Channel UNLIMITED, single drain coroutine in caller scope, flush on maxBatchSize or lingerDuration, onError callback, close semantics) in `src/main/kotlin/io/jpgmq/producer/BatchAccumulator.kt`

### Unit Tests for User Story 5 (Batching Semantics)

- [x] T034 [P] [US5] Unit test: maxBatchSize flush trigger — send exactly maxBatchSize records, verify single batch flush invoked in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`
- [x] T035 [P] [US5] Unit test: lingerDuration flush trigger — send fewer than maxBatchSize records, verify flush after linger elapses in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`
- [x] T036 [P] [US5] Unit test: close() flushes remaining buffered records before returning in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`
- [x] T037 [P] [US5] Unit test: close() waits for in-flight flush to complete before returning in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`
- [x] T038 [P] [US5] Unit test: send() after close() throws ClosedSendChannelException in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`
- [x] T039 [P] [US5] Unit test: onError callback invoked with exception and full failed batch list on flush failure in `src/test/kotlin/io/jpgmq/producer/BatchAccumulatorTest.kt`

**Checkpoint**: BatchAccumulator accumulation/flush/close semantics fully verified via unit tests.

---

## Phase 8: User Story 6 — Topic Config Resolution and Caching (Priority: P2)

**Goal**: Producer resolves and caches topic configuration on first use, avoiding repeated database lookups.

**Status**: COVERED — Core config resolution is implemented in T009. Verification is provided by T014 (non-existent topic error) and T015 (cache hit validation) from Phase 3. No additional tasks required.

---

## Phase 9: Polish & Cross-Cutting Concerns

**Purpose**: OTel metrics wiring, connection safety, and final integration validations

**Status**: COMPLETE (all OTel wiring verified in ProducerImpl, autoCommit safety confirmed via integration tests, full suite passes: 116 tests — 72 unit + 44 integration)

- [x] T040 Wire Instrumentation.recordProducerLatency() calls into ProducerImpl produce and produceBatch paths in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T041 Wire Instrumentation.recordBatchSize() call into ProducerImpl.produceBatch in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T042 Wire Instrumentation.injectTraceContext() before record INSERT in ProducerImpl (merge OTel headers into record headers before JSONB serialization) in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T043 Verify autoCommit restored to true after every produce path (success, failure, exception) in ProducerImpl — add finally block in `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`
- [x] T044 [P] Integration test: verify autoCommit=true on connection after produce (success and failure paths) in `src/integrationTest/kotlin/io/jpgmq/producer/ProducerIntegrationTest.kt`
- [x] T045 Run full test suite (`./gradlew test integrationTest`) and fix any failures

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Setup)**: COMPLETE — already implemented
- **Phase 2 (Foundational)**: No Phase 1 work needed — data classes and utilities only. BLOCKS all user stories
- **Phase 3–8 (User Stories)**: All depend on Phase 2 completion
  - US1 (single produce) → independent
  - US2 (batch produce) → depends on US1 (reuses ProducerImpl single-record logic)
  - US3 (watermark) → independent (separate class, but tests benefit from US1 being available for setup)
  - US4 (compaction) → depends on US1 (extends produce path)
  - US5 (BatchAccumulator) → depends on US2 (calls produceBatch internally)
  - US6 (caching) → no additional tasks (verified by T014 + T015 from US1)
- **Phase 9 (Polish)**: Depends on US1 + US2 minimum (OTel wiring needs produce path)
### Recommended Execution Order

```
Phase 2 (T001–T007) → all parallel
  ↓
Phase 3 / US1 (T008–T015) → sequential within
  ↓
Phase 4 / US2 (T016–T021) → sequential within
  ↓ (can run Phase 5 in parallel with Phase 4 after T008)
Phase 5 / US3 (T022–T027) → sequential within
  ↓
Phase 6 / US4 (T028–T032) → sequential within (needs T008)
  ↓
Phase 7 / US5 (T033–T039) → T033 then T034–T039 parallel
  ↓
Phase 8 / US6 → no tasks (covered by T014/T015)
  ↓
Phase 9 (T040–T045) → mostly sequential
```

### Parallel Opportunities

- **Phase 2**: ALL tasks (T001–T007) are independent files → run all in parallel
- **Phase 3–5**: US1 and US3 can proceed in parallel (different files, independent logic)
- **Phase 7**: All unit tests (T034–T039) can run in parallel after T033
- **Phase 9**: T040–T042 can run in parallel (all edit ProducerImpl but different methods)

---

## Parallel Example: Phase 2 (Foundational)

```bash
# Launch ALL foundational tasks in parallel (different files):
Task T001: "ProducerRecord.kt"
Task T002: "RecordAddress.kt"
Task T003: "HeaderCodec.kt"
Task T004: "Instrumentation.kt"
Task T005: "Producer.kt"
Task T006: "HeaderCodecTest.kt"
Task T007: "ProducerRecordTest.kt"
```

## Parallel Example: User Story 5 Unit Tests

```bash
# After T033 (BatchAccumulator implementation), launch all unit tests in parallel:
Task T034: "maxBatchSize flush trigger"
Task T035: "lingerDuration flush trigger"
Task T036: "close() flushes remaining"
Task T037: "close() waits for in-flight"
Task T038: "send() after close() throws"
Task T039: "onError callback on failure"
```

---

## Implementation Strategy

### MVP First (User Stories 1 + 3)

1. Complete Phase 2: Foundational (data classes, utilities)
2. Complete Phase 3: US1 — Single Record Production
3. Complete Phase 5: US3 — Watermark Safety
4. **STOP and VALIDATE**: Produce records and verify watermark correctness
5. This proves the core invariant: produce + safe-read boundary

### Incremental Delivery

1. Phase 2 → Foundation ready (all data classes, interfaces, utilities)
2. Add US1 → Single produce works → Validate
3. Add US2 → Batch produce works → Validate atomicity
4. Add US3 → Watermark safety proven → Validate cross-session
5. Add US4 → Compaction works → Validate same-key deduplication
6. Add US5 → BatchAccumulator works → Validate flush semantics
7. Phase 9 → OTel wired, autoCommit safety verified

---

## Notes

- [P] tasks = different files, no dependencies
- [Story] label maps task to specific user story for traceability
- Raw JDBC on hot path — no JDBI for ProducerImpl (per LLD and research decisions)
- nextval() OUTSIDE transactions (offset gaps on rollback are intentional)
- Inflight INSERT with auto-commit BEFORE main transaction (core safety invariant)
- Integration tests require Docker Compose: `./scripts/test-up.sh`
- Each integration test creates a topic with UUID suffix to avoid state bleed
- BatchAccumulator unit tests use MockK to mock the Producer interface
