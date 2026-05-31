# Feature Specification: Producer Write Path & Safe-Read Watermark

**Feature Branch**: `002-producer-watermark`  
**Created**: 2026-05-01  
**Status**: Draft  
**Input**: User description: "Build Phase 2 of jpgmq: the producer path and safe-read watermark behavior."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Single Record Production (Priority: P1)

An application developer produces a single message to a topic and receives confirmation of where it was stored (partition and offset). The system ensures the message is durably persisted and immediately readable by consumers once the write commits.

**Why this priority**: This is the foundational write operation. Every other producer feature builds on it.

**Independent Test**: Can be fully tested by producing a single record to a pre-created topic and verifying the returned partition/offset matches a direct database query.

**Acceptance Scenarios**:

1. **Given** a topic with 4 partitions exists, **When** a developer produces a record with a non-null key, **Then** the record is stored in the partition determined by the Murmur3 hash of the key and the returned offset is monotonically increasing for that partition.
2. **Given** a topic exists, **When** a developer produces a record with a null key, **Then** the record is stored in a randomly selected partition.
3. **Given** a topic exists, **When** a developer produces a record with a null value, **Then** a tombstone record is persisted and the returned address is valid.
4. **Given** a topic does NOT exist, **When** a developer attempts to produce, **Then** the system raises an error without creating the topic.

---

### User Story 2 - Atomic Batch Production (Priority: P1)

An application developer produces multiple records as a single atomic batch. All records commit together or fail together.

**Why this priority**: Batch production is critical for throughput and transactional correctness guarantees. Applications often need to write multiple related messages atomically.

**Independent Test**: Can be fully tested by producing a batch of records and verifying all-or-nothing persistence via direct database inspection.

**Acceptance Scenarios**:

1. **Given** a topic with 4 partitions exists, **When** a developer produces a batch of 10 records with various keys, **Then** all 10 records are persisted atomically across their respective partitions and all returned addresses are valid.
2. **Given** a batch production fails mid-write, **When** the transaction rolls back, **Then** no records from the batch are visible in the database.
3. **Given** an empty list of records, **When** produceBatch is called, **Then** the system returns an empty list without performing any database operations.

---

### User Story 3 - Inflight Watermark Visibility Safety (Priority: P1)

Consumers never read records whose producing transaction has not yet committed. The system tracks in-flight producer writes and limits consumer read visibility to offsets below the lowest uncommitted write.

**Why this priority**: This prevents dirty reads across producers and consumers and is fundamental to correctness. Without it, consumers could read records that are subsequently rolled back.

**Independent Test**: Can be fully tested by producing a record in a long-running transaction and verifying the watermark computation excludes uncommitted offsets.

**Acceptance Scenarios**:

1. **Given** a producer begins writing a record but has not committed, **When** the safe watermark is computed for that partition, **Then** the watermark is at most MIN(inflight offset) - 1.
2. **Given** a producer commits its transaction, **When** the safe watermark is next computed, **Then** the inflight entry is removed and the watermark advances.
3. **Given** a producer's transaction rolls back, **When** the safe watermark is computed, **Then** the stale inflight marker continues to block reads at that offset until garbage collected (entries eligible after 30 seconds).
4. **Given** no inflight offsets exist for a partition, **When** the safe watermark is computed, **Then** the watermark equals the sequence's current last_value when the sequence has been used, or last_value - 1 when it has not been used.

---

### User Story 4 - Compaction on Produce (Priority: P2)

For compacted topics, producing a new record with a given key atomically removes all prior records with the same key in the same partition. This keeps only the latest value per key.

**Why this priority**: Compaction is a secondary concern that only applies to compacted topics, but it must be inline with the produce transaction for correctness.

**Independent Test**: Can be fully tested by producing multiple records with the same key to a compacted topic and verifying only the latest record remains.

**Acceptance Scenarios**:

1. **Given** a compacted topic exists and contains 3 records with key "A" at offsets 1, 2, 3, **When** a new record with key "A" is produced at offset 4, **Then** records at offsets 1, 2, 3 are deleted within the same transaction and only offset 4 remains.
2. **Given** a compacted topic exists, **When** a tombstone (null value) with key "B" is produced, **Then** all prior records with key "B" are deleted and the tombstone itself is persisted.
3. **Given** a NON-compacted topic exists, **When** a record with a duplicate key is produced, **Then** no prior records are deleted (compaction does not apply).

---

### User Story 5 - Asynchronous Batch Accumulation (Priority: P2)

A developer configures an accumulator that buffers records and flushes them in batches based on size or time thresholds, reducing per-record transaction overhead.

**Why this priority**: Important for high-throughput use cases but the core produce/batch produce operations must work first.

**Independent Test**: Can be fully tested by sending records through an accumulator, verifying batch boundaries, and testing graceful shutdown semantics.

**Acceptance Scenarios**:

1. **Given** a BatchAccumulator configured with maxBatchSize=5, **When** 5 records are sent, **Then** the accumulator flushes all 5 as a single batch.
2. **Given** a BatchAccumulator configured with lingerDuration=10ms, **When** 2 records are sent and 10ms elapses, **Then** the 2 records are flushed as a single batch.
3. **Given** an active BatchAccumulator with 3 buffered records, **When** close() is called, **Then** the 3 records are flushed before close() returns, and subsequent send() calls throw an exception.
4. **Given** an active BatchAccumulator with an in-flight flush, **When** close() is called, **Then** close() waits for the in-flight flush to complete before returning.

---

### User Story 6 - Topic Config Resolution and Caching (Priority: P2)

The producer resolves and caches topic configuration (partition count, compaction flag) on first use, avoiding repeated database lookups on every produce call.

**Why this priority**: Performance optimization needed for producer path but relies on the base produce flow working first.

**Independent Test**: Can be fully tested by producing to the same topic multiple times and verifying only one config lookup occurs.

**Acceptance Scenarios**:

1. **Given** a topic exists and a producer has never produced to it, **When** the first produce call is made, **Then** the topic config is loaded from the database and cached.
2. **Given** a topic config is already cached, **When** subsequent produce calls are made, **Then** no additional config lookups hit the database.
3. **Given** a topic does not exist in the database, **When** the producer attempts to resolve its config, **Then** an error is raised indicating the topic must be created first.

---

### Edge Cases

- What happens when two producers concurrently produce to the same partition? Each gets a unique offset from `nextval` (sequence guarantees uniqueness); both register independent inflight markers.
- What happens when a produce transaction hangs indefinitely? The inflight marker remains, blocking consumer reads for that partition. The retention GC removes entries older than 30 seconds (eligible after 30s, actual cleanup depends on job interval).
- What happens when `nextval` is called but the subsequent transaction fails? The sequence value is permanently consumed, creating an offset gap. This is intentional and documented.
- What happens when a batch contains records all routed to the same partition? A single inflight entry is registered for that partition using the minimum offset in the batch.
- What happens when a batch produce partially writes records before a failure? The entire transaction rolls back — no records from the batch persist. Inflight markers remain until GC.
- What happens when close() is called on a BatchAccumulator but the final flush fails? The failure is reported via the onError callback. close() still returns.

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: System MUST support producing a single record to a named topic and return the partition number and offset where it was stored.
- **FR-002**: System MUST assign records to partitions using Murmur3 hash of the key (non-null keys) or random selection (null keys).
- **FR-003**: System MUST obtain the next offset via PostgreSQL sequence `nextval()` OUTSIDE the main produce transaction (sequence advance is permanent regardless of commit/rollback).
- **FR-004**: System MUST register an inflight watermark entry with auto-commit BEFORE the main produce transaction begins, making it immediately visible to all other sessions.
- **FR-005**: System MUST delete the inflight watermark entry INSIDE the main produce transaction so it disappears atomically on commit.
- **FR-006**: System MUST support atomic batch production where all records in a batch are committed in a single transaction.
- **FR-007**: System MUST register one inflight marker per partition touched by a batch, using the minimum offset for that partition.
- **FR-008**: System MUST delete all prior records with the same key in the same partition within the produce transaction for compacted topics (inline compaction).
- **FR-009**: System MUST persist tombstone records (null value) and trigger compaction deletion of prior same-key records on compacted topics.
- **FR-010**: System MUST NOT auto-create topics. Producing to a non-existent topic is an error.
- **FR-011**: System MUST cache topic configuration per producer instance with no invalidation or TTL. The cache is immutable for the producer's lifetime. Changes to topic configuration (e.g., partition count) require creating a new producer instance.
- **FR-012**: System MUST provide a BatchAccumulator that flushes when buffer reaches maxBatchSize OR lingerDuration elapses since the first buffered record.
- **FR-013**: BatchAccumulator close() MUST stop accepting new records, flush remaining buffered records, wait for any in-flight flush to complete, and only then return.
- **FR-014**: BatchAccumulator close() MUST be a suspending operation. Callers who need bounded shutdown can wrap with withTimeout().
- **FR-015**: System MUST compute the safe watermark for a partition as MIN(inflight offset) - 1 when inflight entries exist, or the sequence last_value adjusted for `is_called` when none exist.
- **FR-016**: System MUST NOT skip or reorder inflight registration relative to the main transaction — the inflight entry must be visible before the main transaction begins.
- **FR-017**: System MUST restore the connection's autoCommit state to true after each produce operation completes (for pool return safety).
- **FR-018**: System MUST support user-defined headers on producer records. The `_otel_` key prefix is reserved for trace context propagation; constructing a ProducerRecord with any `_otel_`-prefixed header key MUST throw IllegalArgumentException immediately (fail-fast at record creation).
- **FR-019**: System MUST report batch flush failures via the onError callback with signature `(Throwable, List<ProducerRecord>) -> Unit`, providing the exception and the complete list of failed records. No per-record granularity is provided (the batch is atomic). The failed batch is dropped — retry is the caller's responsibility.
- **FR-020**: On transaction rollback, inflight markers MUST remain in the database until the retention job's GC pass removes entries older than 30 seconds.

### Key Entities

- **ProducerRecord**: A message to be written — contains optional key (byte array), value (byte array, null for tombstone), and optional headers (string key-value pairs).
- **RecordAddress**: The location where a record was stored — partition number and offset.
- **Producer**: Interface for synchronous single and batch writes, returning record addresses.
- **BatchAccumulator**: Coroutine-based buffer that accumulates records and flushes via the Producer in configurable batches, with graceful shutdown semantics.
- **WatermarkTracker**: Computes the highest offset safe to read for a partition, consulting inflight markers and sequence state.
- **TopicConfig (cached)**: Metadata about a topic (partition count, compacted flag, retention) cached per producer to avoid repeated lookups.
- **Inflight Offset Entry**: A row in `pgmq_inflight_offsets` that marks an uncommitted offset, blocking consumer reads past that point.
- **HeaderCodec**: Internal utility object (`internal/HeaderCodec`) responsible for serializing `Map<String, String>` to JSON (for JSONB INSERT) and deserializing JSON strings back to Map (shared by both producer and consumer paths).

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A single-record produce operation returns a valid RecordAddress and the record is queryable from the database within the same test.
- **SC-002**: A batch of 100 records produces atomically — either all 100 are visible in the database or none are (on failure).
- **SC-003**: The safe watermark never returns an offset equal to or greater than any uncommitted inflight entry for that partition.
- **SC-004**: Compaction on a compacted topic leaves exactly 1 record per key per partition after each produce (excluding tombstones that are retained for eventual GC).
- **SC-005**: The BatchAccumulator flushes buffered records within lingerDuration and does not exceed maxBatchSize per flush.
- **SC-006**: BatchAccumulator close() returns only after all buffered records have been flushed (or reported via onError).
- **SC-007**: Topic configuration is loaded from the database at most once per topic per producer instance lifetime (caching confirmed via test assertions).
- **SC-008**: Producing to a non-existent topic raises an error without any database side effects.
- **SC-009**: Concurrent producers to the same partition produce records with non-overlapping offsets, and the watermark correctly tracks both inflight entries.

## Assumptions

- Phase 1 (foundation and admin) is complete: Flyway migrations, TopicAdmin, ConnectionManager, internal utilities (Naming, PartitionSelector, AdvisoryLocks) are all implemented and tested.
- PostgreSQL 17 Alpine is the only target database. No other databases are supported.
- The OTel Instrumentation class is created in this phase with `injectTraceContext()` and `extractTraceContext()` for header propagation plus active producer metric recording (`jpgmq.producer.latency_ms` histogram, `jpgmq.producer.batch_size` histogram). Full distributed tracing spans (creating/ending spans per produce call) are deferred to a later phase.
- Kotlin Coroutines are available for BatchAccumulator async behavior. The Producer interface uses suspend functions.
- The HikariCP connection pool is configured and ConnectionManager is operational.
- The retention job (responsible for inflight GC) is NOT part of this phase — stale inflight markers will persist until that is implemented.
- Consumer poll and offset commit are NOT part of this phase — watermark correctness is validated independently of consumer behavior.

## Clarifications

### Session 2026-05-01

- Q: Should the Phase 2 producer emit metric recordings (latency, batch_size) or defer all observability? → A: Emit producer metrics (latency_ms, batch_size histograms) in Phase 2; defer only tracing spans to a later phase.
- Q: Where should header JSON serialization/deserialization logic be owned? → A: Dedicated `internal/HeaderCodec` object with `toJson(Map<String, String>)` and `fromJson(String)` methods.
- Q: How should reserved `_otel_` header prefix be enforced? → A: Fail-fast at ProducerRecord construction via `require()` throwing IllegalArgumentException.
- Q: What is the batch failure callback contract? → A: Batch-level only: `(Throwable, List<ProducerRecord>) -> Unit` — entire failed batch returned. No per-record granularity (atomic transaction means partial success is impossible).
- Q: Is there any topic config cache invalidation mechanism? → A: No invalidation. Cache is immutable for producer instance lifetime; restart required to pick up config changes (e.g., added partitions).
