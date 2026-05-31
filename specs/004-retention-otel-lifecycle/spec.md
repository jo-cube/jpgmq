# Feature Specification: Retention, OTel, Lifecycle & E2E Validation

**Feature Branch**: `004-retention-otel-lifecycle`  
**Created**: 2026-05-15  
**Status**: Draft  
**Input**: User description: "Build Phase 4 of jpgmq: retention cleanup, OpenTelemetry instrumentation, final lifecycle hardening, and end-to-end validation."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Retention Job Cleans Up Expired Records (Priority: P1)

A library consumer that is assigned a partition automatically starts a background retention job for that partition. The job periodically deletes records older than the configured retention window, ensuring bounded storage growth without operator intervention.

**Why this priority**: Without retention, topic tables grow unboundedly. This is the primary data-hygiene mechanism and a prerequisite for production readiness.

**Independent Test**: Can be fully tested by configuring a topic with a short `retention_ms`, producing records, waiting for the retention interval to elapse, and verifying that old records are deleted from the partition table.

**Acceptance Scenarios**:

1. **Given** a non-compacted topic with `retention_ms = 5000` and records older than 5 seconds, **When** the retention job fires, **Then** records older than 5 seconds are deleted from the partition table.
2. **Given** a compacted topic with `retention_ms = 5000` and tombstone records (value=NULL) older than 5 seconds, **When** the retention job fires, **Then** only tombstone records older than 5 seconds are deleted; non-tombstone records remain.
3. **Given** a retention job for a partition, **When** a second consumer attempts to start a retention job for the same partition, **Then** only one instance runs (advisory lock class=4 ensures election) and the second exits immediately.
4. **Given** a consumer that loses a partition during rebalance, **When** the partition is revoked, **Then** the retention job for that partition is stopped and the advisory lock is released.

---

### User Story 2 - Abandoned Inflight Marker Cleanup (Priority: P1)

The retention job cleans up stale entries in `pgmq_inflight_offsets` left by crashed producers. This prevents permanent consumer read-blocking from abandoned markers.

**Why this priority**: Without inflight GC, a single crashed producer permanently blocks consumer progress for that partition. This is a correctness requirement.

**Independent Test**: Can be tested by inserting a stale inflight marker with `acquired_at` older than 30 seconds, running the retention job, and verifying the marker is removed.

**Acceptance Scenarios**:

1. **Given** an inflight marker with `acquired_at` older than 30 seconds, **When** the retention job fires, **Then** the marker is deleted from `pgmq_inflight_offsets`.
2. **Given** an inflight marker less than 30 seconds old, **When** the retention job fires, **Then** the marker is NOT deleted (active producer may still commit).
3. **Given** no `retention_ms` configured on the topic, **When** the retention job fires, **Then** inflight cleanup STILL runs (it is unconditional).
4. **Given** default configuration (60s interval, 30s threshold), **When** a producer crashes after inserting an inflight marker, **Then** the worst-case blocking duration for consumers is approximately 90 seconds.

---

### User Story 3 - OpenTelemetry Metrics Emission (Priority: P2)

The library emits standardized OTel metrics covering producer performance, consumer health, and rebalance activity, enabling operators to monitor system behavior via existing OTel-compatible dashboards.

**Why this priority**: Observability is critical for production operation. Metrics allow capacity planning, alerting, and debugging without code changes. Depends on functional correctness (P1 stories) being established first.

**Independent Test**: Can be tested by configuring an in-memory OTel SDK, performing produce/consume/rebalance operations, and asserting that expected metric values are recorded.

**Acceptance Scenarios**:

1. **Given** a producer sends a batch of records, **When** the batch completes, **Then** `jpgmq.producer.latency_ms` is recorded with the end-to-end produce time.
2. **Given** a BatchAccumulator flushes N records, **When** the flush completes, **Then** `jpgmq.producer.batch_size` is recorded with value N.
3. **Given** a consumer polls for records, **When** the poll returns, **Then** `jpgmq.consumer.poll_latency_ms` is recorded with the poll duration.
4. **Given** a consumer with committed offset X and watermark Y, **When** lag is computed, **Then** `jpgmq.consumer.lag` is recorded with value (Y - X) per partition.
5. **Given** a rebalance is triggered, **When** the rebalance completes, **Then** `jpgmq.rebalance.count` is incremented by 1.

---

### User Story 4 - Distributed Trace Propagation (Priority: P2)

Produce and consume operations are linked by a distributed trace. The producer injects OTel trace context into message headers at produce time; the consumer extracts it and creates a child span, enabling end-to-end latency analysis across producer-consumer boundaries.

**Why this priority**: Trace propagation enables debugging of latency issues across boundaries. Important for production but not a blocking correctness requirement.

**Independent Test**: Can be tested by producing a message with an active OTel span, consuming it, and verifying the consumer's extracted context matches the producer's trace ID.

**Acceptance Scenarios**:

1. **Given** a producer with an active OTel span, **When** a record is produced, **Then** the headers JSONB contains `_otel_traceparent` and optionally `_otel_tracestate`.
2. **Given** a consumer reads a record with `_otel_traceparent` in headers, **When** `poll()` returns the `ConsumerRecord`, **Then** the library-created `jpgmq.consume` span is a child of the producer's `jpgmq.produce` span and has already ended (span scope closed at delivery).
3. **Given** a consumer reads a record with `_otel_` prefixed header keys, **When** the `ConsumerRecord` is delivered to the caller, **Then** the `headers` map exposed to the caller does NOT include `_otel_` prefixed keys (they are internal transport).

---

### User Story 5 - Graceful Shutdown and Resource Lifecycle (Priority: P2)

All resources (consumers, batch accumulators, the client itself) support graceful shutdown that drains in-progress work, releases advisory locks, and closes connections cleanly without orphaning background coroutines.

**Why this priority**: Clean shutdown prevents advisory lock leaks, orphaned heartbeats, and delayed rebalances. Essential for production rolling deployments.

**Independent Test**: Can be tested by starting a consumer, producing/consuming records, then calling close() and verifying that all advisory locks are released, heartbeat stops, and the connection is closed.

**Acceptance Scenarios**:

1. **Given** a consumer with assigned partitions, **When** `consumer.close()` is called, **Then** membership is deleted, advisory locks are released, retention jobs are stopped, and pinned connection is closed.
2. **Given** a BatchAccumulator with buffered records, **When** `accumulator.close()` is called, **Then** remaining records are flushed before returning (no built-in timeout — caller wraps with `withTimeout` for bounded shutdown), and subsequent `send()` calls throw.
3. **Given** a JpgmqClient with active consumers and producers, **When** `client.close()` is called, **Then** the internal CoroutineScope is cancelled and the connection pool is closed.
4. **Given** a consumer whose pinned connection drops unexpectedly, **When** the connection error is detected, **Then** the consumer attempts to rejoin the group (triggering rebalance).

---

### User Story 6 - End-to-End Producer-Consumer Flow (Priority: P3)

A complete integration path validates that messages produced to a multi-partition topic are consumed in offset order within each partition, with correct commit semantics and no data loss.

**Why this priority**: This is the full-system validation story. Lower priority because it is a composite test of P1/P2 capabilities rather than new functionality.

**Independent Test**: Can be tested by producing N messages across partitions, consuming all of them with a consumer group, committing offsets, and verifying that count(consumed) == N with per-partition ordering preserved.

**Acceptance Scenarios**:

1. **Given** a topic with 4 partitions and a consumer group with 2 consumers, **When** 1000 records are produced, **Then** all 1000 records are consumed exactly once across the two consumers, with per-partition order maintained.
2. **Given** a compacted topic, **When** multiple versions of the same key are produced, **Then** a consumer only sees the latest version of each key.
3. **Given** 3 consumers in a group, **When** one consumer is killed mid-consumption, **Then** rebalance completes and the remaining 2 consumers receive the orphaned partitions.

---

### Edge Cases

- What happens when a retention job's pinned connection drops while holding the advisory lock? (Lock is released by Postgres automatically on session close; the next retention attempt re-acquires it.)
- How does the system behave when `retention_ms` is set to 0? (Should be treated as "no retention" — nothing is deleted.)
- What if OTel is not configured (no-op SDK)? (All metric/trace calls should be no-ops; the library must not throw or degrade.)
- What happens if a consumer close() is interrupted before completion? (JpgmqClient.close() cancels all remaining coroutines non-cooperatively as documented.)
- What if the retention job fires but the partition table no longer exists? (SQL should handle gracefully — no unhandled exceptions.)
- What if a consumer is assigned a partition with a very large backlog of inflight markers all older than 30s? (All are deleted in a single cleanup pass.)

## Clarifications

### Session 2026-05-15

- Q: What attributes/tags should the 4 non-lag metrics carry? → A: `topic` on all metrics; `group_id`+`partition` added on consumer metrics; `group_id`+`topic` added on rebalance — matches Kafka client conventions, avoids high-cardinality explosion.
- Q: When does the producer trace span start and end? → A: Span starts at `Producer.send()` / flush trigger entry and ends on DB INSERT commit — covers full library latency including any linger/batching wait.
- Q: What is the scope of the consumer child span? → A: Span starts when `poll()` extracts the record from the DB result set and ends when `ConsumerRecord` is returned to the caller — library-visible delivery only; caller manages any downstream span.
- Q: Is the retention interval configurable, and at what granularity? → A: Configurable globally via `JpgmqClient.Builder.retentionIntervalMs(Long)`, default 60 000 ms. The inflight GC threshold (30s) is a hardcoded correctness invariant and is not configurable.
- Q: Does `BatchAccumulator.close()` / `consumer.close()` have a built-in timeout? → A: No built-in timeout on either. Both suspend until work completes. Callers requiring a bounded deadline MUST wrap with `kotlinx.coroutines.withTimeout { ... }`. This is a documented caller responsibility, not a library guarantee.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: The retention job MUST be started by the consumer assigned to a partition, not by a standalone background service.
- **FR-002**: Retention election MUST use `pg_try_advisory_lock` with advisory lock class 4. If the lock is not acquired, the job MUST exit immediately without error.
- **FR-003**: For non-compacted topics with `retention_ms` configured, the retention job MUST delete all records with `produced_at` older than `retention_ms` milliseconds.
- **FR-004**: For compacted topics with `retention_ms` configured, the retention job MUST delete only tombstone records (value IS NULL) with `produced_at` older than `retention_ms` milliseconds.
- **FR-005**: The retention job MUST always clean up abandoned inflight markers in `pgmq_inflight_offsets` with `acquired_at` older than 30 seconds, regardless of whether `retention_ms` is configured.
- **FR-006**: The retention job MUST release the advisory lock when the consumer is revoked from the partition or shuts down.
- **FR-007**: The retention job's default run interval MUST be 60 000 ms. The first pass MUST occur after one full interval, not immediately on start. The interval is configurable globally via `JpgmqClient.Builder.retentionIntervalMs(Long)`. The inflight GC threshold (30 seconds) is a hardcoded correctness invariant and MUST NOT be exposed as a configuration option.
- **FR-008**: The library MUST emit an OTel histogram metric `jpgmq.producer.latency_ms` recording end-to-end produce duration. Attributes: `topic`.
- **FR-009**: The library MUST emit an OTel histogram metric `jpgmq.producer.batch_size` recording records per batch flush. Attributes: `topic`.
- **FR-010**: The library MUST emit an OTel histogram metric `jpgmq.consumer.lag` recording (watermark - committed_offset) per partition. Attributes: `topic`, `group_id`, `partition`.
- **FR-011**: The library MUST emit an OTel histogram metric `jpgmq.consumer.poll_latency_ms` recording poll duration. Attributes: `topic`, `group_id`, `partition`.
- **FR-012**: The library MUST emit an OTel counter metric `jpgmq.rebalance.count` incremented on each completed rebalance. Attributes: `topic`, `group_id`.
- **FR-013**: The producer MUST start an OTel span named `jpgmq.produce` at `Producer.send()` / flush trigger entry, inject the current trace context into message headers using `_otel_` prefixed keys (`_otel_traceparent`, `_otel_tracestate`), and end the span when the DB INSERT commits.
- **FR-014**: The consumer MUST extract OTel trace context from `_otel_` prefixed header keys and create a child span named `jpgmq.consume`. The span MUST start when `poll()` extracts the record from the DB result set and MUST end when the `ConsumerRecord` is returned to the caller. Callers manage any downstream span for their own processing.
- **FR-015**: The `ConsumerRecord` delivered to the caller MUST NOT expose `_otel_` prefixed headers. These are internal transport keys.
- **FR-016**: When `consumer.close()` is called, the consumer MUST delete its membership record, release all partition advisory locks, stop all retention jobs, and close its pinned connection.
- **FR-017**: When `BatchAccumulator.close()` is called, it MUST flush all remaining buffered records before returning — with no built-in timeout. After close returns, `send()` MUST throw `ClosedSendChannelException`. Callers requiring a bounded deadline MUST wrap with `withTimeout { accumulator.close() }`.
- **FR-018**: When `JpgmqClient.close()` is called, it MUST cancel the internal CoroutineScope and close the connection pool.
- **FR-019**: The library MUST function correctly when no OTel SDK is configured (no-op telemetry). Metric and trace calls MUST not throw or cause degradation.
- **FR-020**: `retention_ms = 0` or `retention_ms = null` MUST be treated as "no retention configured" — no records are deleted by the retention job (inflight cleanup still runs).

### Key Entities

- **RetentionJob**: Background coroutine per partition; responsible for record expiry, tombstone expiry, and inflight GC. Lifecycle bound to consumer partition assignment.
- **Instrumentation**: Singleton managing OTel tracer, meter, propagator. Provides metric recording and trace context injection/extraction.
- **ConsumerRecord**: Delivered to callers with user-visible headers only (`_otel_` keys filtered out).
- **BatchAccumulator**: Buffered async producer with graceful-close semantics.
- **JpgmqClient**: Top-level resource owner; cancels scope and pool on close.

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A producer can write messages and a consumer reads them in per-partition order with correct offset semantics in an end-to-end test spanning multiple partitions and consumers. — **PASS** (`ProducerConsumerE2ETest`: 1000 records, 4 partitions, 2 consumers, exactly-once + ordering)
- **SC-002**: Consumer group rebalancing reassigns partitions correctly when members join, leave, or crash — verified by a 3-consumer simulation. — **PASS** (`RebalanceE2ETest`: 3 consumers, kill one, survivors cover all 6 partitions; commits after partition revocation are tolerated as at-least-once rebalance races)
- **SC-003**: Compaction removes superseded records inline at produce time, and the retention job removes tombstones older than the retention window. — **PASS** (`CompactionE2ETest`: inline compaction verified + tombstone retention expiry)
- **SC-004**: The inflight watermark mechanism prevents consumers from reading uncommitted records under concurrent producer load, with abandoned markers cleared within 90 seconds (worst case with default settings). — **PASS** (`RetentionJobIntegrationTest`: inflight GC with 30s threshold; worst case = 30s + 60s interval = ~90s)
- **SC-005**: Consumer lag is observable via the `lag()` API and recorded as an OTel metric with per-partition granularity. — **PASS** (existing `recordConsumerLag()` with `jpgmq.topic`, `jpgmq.group_id`, `jpgmq.partition` attributes; verified in `InstrumentationTest`)
- **SC-006**: A distributed trace connects a producer span to the corresponding consumer span via propagated headers — verified by trace ID matching in an end-to-end test. — **PASS** (`DistributedTracingE2ETest` + `OTelIntegrationTest`: parent-child span linkage via `_otel_` headers)
- **SC-007**: All integration and end-to-end tests pass against a Docker Compose PostgreSQL 17 Alpine instance in a clean environment. — **PASS** (`./gradlew integrationTest` BUILD SUCCESSFUL)
- **SC-008**: Graceful shutdown of consumers and the client releases all advisory locks and connections with no built-in library timeout. No resource leaks are observed post-close. Callers requiring bounded shutdown time MUST use `withTimeout { ... }` around `close()` calls. — **PASS** (`ConsumerIntegrationTest`: membership deleted, `pg_locks` empty, idempotent close)

## Assumptions

- Phases 1-3 have been completed: foundation, admin, producer, watermark, consumer, and rebalance are implemented and passing tests.
- The Docker Compose test environment (Postgres 17 Alpine on port 5433) is the target runtime for all integration and E2E tests.
- OpenTelemetry SDK is an optional runtime dependency — the library uses the OTel API and functions correctly with the no-op implementation.
- Callers are expected to close consumers and batch accumulators before calling `JpgmqClient.close()` for orderly shutdown. If they do not, background coroutines are cancelled non-cooperatively.
- `retention_ms` values of 0 and null are semantically equivalent: no time-based record deletion occurs.
- Current code and tests are authoritative. The LLD/HLD/PRD documents are historical planning references and should be updated when confirmed stale.
