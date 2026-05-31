# Research: Producer Write Path & Safe-Read Watermark

**Feature**: 002-producer-watermark  
**Date**: 2026-05-01

## Research Tasks

### 1. Raw JDBC vs JDBI on Hot Producer Path

**Decision**: Raw JDBC (java.sql.Connection + PreparedStatement)

**Rationale**: 
- The source code and tests use raw JDBC for the producer write path (`ProducerImpl.kt`). This preserves precise transaction and autocommit control required by the inflight watermark protocol.
- The hot path requires precise control over `autoCommit` state transitions: auto-commit for `nextval()` and inflight registration, then `autoCommit = false` for the main transaction.
- JDBI's `Handle` abstraction manages connection lifecycle automatically, which conflicts with the need to control `autoCommit` transitions within a single connection borrow.
- Performance: eliminates JDBI's reflection-based mapping and lambda overhead on every produce call.

**Alternatives considered**:
- JDBI 3 `Handle` with `useTransaction{}`: Rejected because the protocol requires interleaving auto-committed statements (nextval, inflight INSERT) with a transactional block on the SAME connection, which doesn't map cleanly to JDBI's transactional abstraction.
- Kotlin Exposed DSL: Not in dependency tree; adds type-safe queries but same connection-control problem.

---

### 2. Header Serialization Strategy (HeaderCodec)

**Decision**: Dedicated `internal/HeaderCodec` object using manual JSON serialization (no external JSON library)

**Rationale**:
- The LLD and spec clarification (Session 2026-05-01) specify a dedicated `internal/HeaderCodec` object.
- Headers are `Map<String, String>` (simple key-value pairs). No nested structures, no complex types.
- PostgreSQL stores them as JSONB. The serialization is trivial: `{"key1":"val1","key2":"val2"}`.
- Adding Jackson/Gson for just this would bloat the dependency tree of an embedded library.
- Manual serialization handles escaping (quotes, backslashes, unicode) correctly for all valid string values.

**Alternatives considered**:
- Jackson ObjectMapper: Overkill for flat string maps; adds ~2MB to library size; creates reflection concerns.
- kotlinx.serialization: Adds compiler plugin dependency; unnecessary for simple maps.
- PostgreSQL `to_jsonb()` cast: Would require passing individual key-value pairs differently; complicates the INSERT statement.

---

### 3. Transaction Boundary Protocol — Inflight Watermark

**Decision**: Three-phase protocol on a single pooled connection with autoCommit state transitions

**Rationale**:
- The LLD §5 defines the exact protocol:
  1. `nextval()` with autoCommit=true (sequence advance is permanent)
  2. INSERT into `pgmq_inflight_offsets` with autoCommit=true (immediately visible to other sessions)
  3. Set autoCommit=false, INSERT record, [compaction DELETE], DELETE inflight, COMMIT
  4. Restore autoCommit=true for pool return
- Using a single connection (not two separate connections) is critical for efficiency — avoids extra pool checkout overhead per produce call.
- The inflight INSERT being auto-committed BEFORE the main transaction ensures other sessions (consumers computing watermark) see the marker immediately. This is the core safety invariant.

**Alternatives considered**:
- Two separate connections (one for inflight, one for main tx): Doubles pool pressure; adds coordination complexity; no correctness benefit since inflight INSERT is auto-committed anyway.
- Advisory locks instead of inflight table: Would require consumers to check lock state (complex); doesn't survive producer crashes cleanly; non-standard pattern.

---

### 4. Batch Inflight Strategy

**Decision**: One inflight entry per partition touched by the batch, using the minimum offset for that partition

**Rationale**:
- The LLD §5 `writeBatch()` specifies this approach.
- Registering MIN(offset) per partition blocks consumers from reading ANY offset in the batch for that partition, which is correct since the batch is atomic (all-or-nothing).
- This minimizes the number of rows inserted into `pgmq_inflight_offsets` (one per partition rather than one per record).
- On commit, all inflight entries for the batch are deleted inside the transaction.

**Alternatives considered**:
- One inflight entry per record: Correct but wasteful — more INSERT/DELETE overhead. Since the batch is atomic, blocking at the MIN is sufficient.
- Single inflight entry with lowest offset across all partitions: Incorrect — would over-block partitions not actually involved in the batch.

---

### 5. Topic Config Caching Strategy

**Decision**: `ConcurrentHashMap<String, TopicConfig>` with no invalidation, no TTL

**Rationale**:
- The spec (FR-011) and clarification explicitly state: cache is immutable for producer instance lifetime. No invalidation, no TTL.
- Changes to topic config (e.g., added partitions) require creating a new Producer instance.
- `ConcurrentHashMap.getOrPut()` provides thread-safe lazy initialization.
- Simple, zero-overhead after first lookup per topic.

**Alternatives considered**:
- Caffeine/Guava LoadingCache with TTL: Adds complexity and dependency for a case the spec explicitly says isn't needed.
- Per-call database lookup: Violates performance requirements (SC-007).
- Volatile field with manual check-and-set: ConcurrentHashMap is cleaner and correct.

---

### 6. BatchAccumulator Concurrency Model

**Decision**: Kotlin Channel (UNLIMITED capacity) + single coroutine drain loop in caller-provided CoroutineScope

**Rationale**:
- The LLD §5 `BatchAccumulator.kt` specifies this exact approach.
- Channel provides thread-safe, coroutine-native producer-consumer queue.
- UNLIMITED capacity means `send()` never suspends (non-blocking for callers).
- Single drain loop avoids concurrency issues in batch assembly.
- Caller-provided CoroutineScope (Constitution Principle XIV: No Hidden Concurrency).
- `close()` closes the channel, waits for drain loop to flush remaining records.

**Alternatives considered**:
- Mutex-protected list + ticker: More complex; harder to get correct flush-on-close semantics.
- Java BlockingQueue + thread: Violates "no hidden concurrency" principle; requires manual thread management.
- Flow-based approach: Harder to implement bounded linger + size triggers cleanly.

---

### 7. OTel Integration Scope for Phase 2

**Decision**: Metrics only (producer latency histogram, batch size histogram). No tracing spans. Trace context injection into headers.

**Rationale**:
- The spec assumption explicitly states: "Full distributed tracing spans (creating/ending spans per produce call) are deferred to a later phase."
- Phase 2 emits `jpgmq.producer.latency_ms` and `jpgmq.producer.batch_size` histograms.
- Trace context is injected into headers via `Instrumentation.injectTraceContext()` so consumer spans in a later phase can link back to the producer.
- The `Instrumentation` class accepts OpenTelemetry API as constructor arg (no-op if not configured).

**Alternatives considered**:
- Full span-per-produce: Deferred per spec; would add complexity and overhead prematurely.
- No OTel at all in Phase 2: Would lose context propagation for later consumer phases; metrics are cheap.

---

### 8. Integration Test: Inflight Visibility from Separate Connection

**Decision**: Test uses two separate JDBC connections — one holds an uncommitted produce transaction while the other queries `pgmq_inflight_offsets` and verifies the marker is visible.

**Rationale**:
- The spec (User Story 3, SC-003) and user input require proving inflight markers are visible from a separate connection.
- The test must demonstrate the core safety invariant: the inflight INSERT (auto-committed) is visible to other sessions even while the main transaction is still open.
- Uses raw DataSource connections (not HikariCP pool) to guarantee two truly independent sessions.

**Alternatives considered**:
- Single-connection test with savepoints: Doesn't prove cross-session visibility (the whole point of the invariant).
- Mocking the watermark: Would test logic but not the actual Postgres behavior that guarantees safety.

---

### 9. Integration Test: Compaction Inline Deletion

**Decision**: Test produces multiple records with the same key to a compacted topic, then produces a new record with that key and verifies prior records are deleted within the same transaction.

**Rationale**:
- The spec (User Story 4, SC-004) requires proving only the latest record per key remains.
- The test verifies the DELETE happens inside the produce transaction by checking that after commit, only the new record exists.
- Also tests tombstone behavior: producing a null-value record with a key deletes all prior records with that key.

**Alternatives considered**:
- Background compaction job test: Incorrect — the constitution (Principle XI) mandates inline compaction in the producer's transaction, not background.
- Testing via consumer poll: Consumer isn't implemented in this phase; direct DB query is more appropriate.

---

### 10. `_otel_` Header Prefix Enforcement

**Decision**: `require()` check in `ProducerRecord` constructor (init block). Throws `IllegalArgumentException` at record construction time.

**Rationale**:
- The spec (FR-018) mandates fail-fast at record creation.
- The LLD §5 `ProducerRecord.kt` shows this exact pattern.
- Fail-fast at construction prevents invalid records from ever entering the BatchAccumulator or reaching the database layer.
- `IllegalArgumentException` is the idiomatic Kotlin exception for precondition violations.

**Alternatives considered**:
- Validation at produce-time: Delays error detection; records may accumulate in BatchAccumulator before failing.
- Silent stripping of `_otel_` keys: Hides bugs in application code; violates principle of explicit behavior.

---

## Summary of All Decisions

| # | Topic | Decision | 
|---|-------|----------|
| 1 | Hot path data access | Raw JDBC (not JDBI) |
| 2 | Header serialization | Manual JSON in `internal/HeaderCodec` |
| 3 | Transaction boundaries | Three-phase on single connection with autoCommit transitions |
| 4 | Batch inflight | One entry per partition, MIN offset |
| 5 | Config caching | ConcurrentHashMap, no invalidation, no TTL |
| 6 | BatchAccumulator model | Kotlin Channel + coroutine drain loop |
| 7 | OTel scope | Metrics + context injection; no spans |
| 8 | Inflight test strategy | Two-connection cross-session visibility proof |
| 9 | Compaction test strategy | Direct DB query after inline deletion |
| 10 | Header validation | require() in ProducerRecord init block |

All research items resolved. No NEEDS CLARIFICATION remains.
