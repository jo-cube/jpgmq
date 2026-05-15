# Implementation Plan: Producer Write Path & Safe-Read Watermark

**Branch**: `002-producer-watermark` | **Date**: 2026-05-01 | **Spec**: `specs/002-producer-watermark/spec.md`
**Input**: Feature specification from `/specs/002-producer-watermark/spec.md`

## Summary

Implement the producer write path (single-record and atomic batch), inflight watermark protocol for safe-read visibility, inline compaction for compacted topics, asynchronous batch accumulation via `BatchAccumulator`, per-producer topic config caching, and the `WatermarkTracker` component. Uses raw JDBC on the hot producer path as specified by the LLD. Preserves all transaction-boundary and inflight-watermark invariants (auto-commit for nextval/inflight registration, transactional record insert + compaction + inflight delete).

## Technical Context

**Language/Version**: Kotlin 2.0.21 (JVM 17)  
**Primary Dependencies**: HikariCP 5.1.0 (connection pooling), Flyway 10.21.0 (metadata only — already applied in Phase 1), JDBI 3.45.4 (available but not used on hot path), Guava 33.3.1-jre (Murmur3 hashing via `PartitionSelector`), OpenTelemetry SDK 1.38.0 (metrics — `Instrumentation` class), Kotlin Coroutines 1.9.0 (for `BatchAccumulator`), PostgreSQL JDBC 42.7.4, SLF4J 2.0.16  
**Storage**: PostgreSQL 17 Alpine (single node, Docker Compose for tests)  
**Testing**: JUnit 5 + MockK (unit), JUnit 5 + Docker Compose (integration, `@Tag("integration")`, separate `integrationTest` source set)  
**Target Platform**: JVM (embedded library — no standalone process)  
**Project Type**: Library (embedded dependency, no network surface)  
**Performance Goals**: Single produce < 5ms p95 (on local Docker Compose), batch of 100 records < 50ms (informational targets — formal benchmarking infrastructure deferred to a dedicated phase)  
**Constraints**: Raw JDBC on hot producer write path (no JDBI abstraction overhead); sequence calls OUTSIDE transactions (intentional offset gaps); inflight markers auto-committed BEFORE main transaction  
**Scale/Scope**: Concurrent multi-instance producers sharing same Postgres; up to 256 partitions per topic; ConcurrentHashMap for topic config cache

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| # | Principle | Phase 2 Compliance | Status |
|---|-----------|-------------------|--------|
| I | LLD as Authoritative Spec | All implementations follow LLD §5 (Producer), §6 (WatermarkTracker), §3 (internal utilities). Raw JDBC on hot path, API signatures match LLD exactly | PASS |
| II | Library, Not Broker | No standalone process. Producer is instantiated from JpgmqClient. No network listener | PASS |
| III | Explicit Creation | Producer throws `IllegalStateException` for non-existent topics. No auto-creation on produce | PASS |
| IV | Flyway Scope Boundary | No new Flyway migrations. Metadata tables (`pgmq_inflight_offsets`) already exist from V1. Topic DDL remains TopicAdmin only | PASS |
| V | Blocking Advisory Locks for DDL | N/A — Producer does not perform DDL. Uses existing topic tables | N/A |
| VI | Session-Scoped Locks on Pinned Connections | N/A — Producer uses pooled connections only. Pinned is consumer-side | N/A |
| VII | Sequence Calls Outside Transactions | `nextval()` called on auto-commit connection BEFORE main transaction. Offset gaps from rollbacks are intentional | PASS |
| VIII | Inflight Watermark Protocol | INSERT with auto-commit BEFORE tx, DELETE INSIDE tx. Stale markers remain until GC. WatermarkTracker returns MIN(inflight) - 1 | PASS |
| IX | Sequence `is_called` Awareness | WatermarkTracker uses `last_value` from sequence state when no inflights exist (consumer reads query uses this) | PASS |
| X | Monotonic Offset Commits | N/A — no consumer commit in this phase | N/A |
| XI | Inline Compaction | DELETE of superseded records happens INSIDE the producer's transaction for compacted topics. Tombstone persisted, prior same-key records deleted | PASS |
| XII | Retention Job Ownership | N/A — retention job not implemented in this phase. Stale inflights persist until future retention implementation | N/A |
| XIII | OpenTelemetry Context Propagation | `Instrumentation.injectTraceContext()` called before INSERT. `_otel_` prefix keys reserved and enforced at ProducerRecord construction | PASS |
| XIV | No Hidden Concurrency | BatchAccumulator runs in caller-provided CoroutineScope. No threads started without caller awareness | PASS |
| XV | Docker Compose for Integration Tests | Integration tests use Docker Compose Postgres 17 Alpine on port 5433. No Testcontainers | PASS |
| XVI | Test-First Development | Tests for inflight visibility, compaction, batch atomicity written alongside implementation | PASS |
| XVII | v1 Scope Discipline | No out-of-scope features. No exactly-once, no multi-topic, no DLQ | PASS |

**Gate result: ALL PASS — no violations, no justification needed.**

## Project Structure

### Documentation (this feature)

```text
specs/002-producer-watermark/
├── plan.md              # This file
├── research.md          # Phase 0 output
├── data-model.md        # Phase 1 output
├── quickstart.md        # Phase 1 output
├── contracts/           # Phase 1 output (public API contracts)
└── tasks.md             # Phase 2 output (NOT created by /speckit.plan)
```

### Source Code (repository root)

```text
src/
├── main/
│   ├── kotlin/
│   │   └── io/jpgmq/
│   │       ├── JpgmqClient.kt              # Updated: add producer() factory, OTel, CoroutineScope
│   │       ├── admin/
│   │       │   ├── TopicAdmin.kt            # Existing (Phase 1)
│   │       │   ├── TopicConfig.kt           # Existing (Phase 1)
│   │       │   └── ConsumerGroupConfig.kt   # Existing (Phase 1)
│   │       ├── producer/
│   │       │   ├── Producer.kt              # Interface (produce, produceBatch)
│   │       │   ├── ProducerImpl.kt          # Core write path — raw JDBC
│   │       │   ├── ProducerRecord.kt        # Data class + _otel_ validation
│   │       │   ├── RecordAddress.kt         # (partitionNum, offset) result
│   │       │   └── BatchAccumulator.kt      # Coroutine-based batch buffer
│   │       ├── watermark/
│   │       │   └── WatermarkTracker.kt      # Safe watermark computation
│   │       ├── otel/
│   │       │   └── Instrumentation.kt       # OTel metrics + trace context
│   │       ├── internal/
│   │       │   ├── AdvisoryLocks.kt         # Existing (Phase 1)
│   │       │   ├── Naming.kt               # Existing (Phase 1)
│   │       │   ├── PartitionSelector.kt     # Existing (Phase 1)
│   │       │   └── HeaderCodec.kt           # NEW: JSON serialization for headers
│   │       └── connection/
│   │           └── ConnectionManager.kt     # Existing (Phase 1)
│   └── resources/
│       └── db/migration/
│           └── V1__create_metadata_tables.sql  # Existing (Phase 1, unchanged)
├── test/
│   └── kotlin/
│       └── io/jpgmq/
│           ├── producer/
│           │   └── BatchAccumulatorTest.kt  # Unit: linger/count flush, close semantics
│           └── internal/
│               ├── PartitionSelectorTest.kt # Existing (Phase 1)
│               ├── NamingTest.kt            # Existing (Phase 1)
│               └── HeaderCodecTest.kt       # Unit: JSON round-trip, empty/null
└── integrationTest/
    └── kotlin/
        └── io/jpgmq/
            ├── producer/
            │   └── ProducerIntegrationTest.kt   # Single/batch write, compaction, inflight visibility
            └── watermark/
                └── WatermarkTrackerIntegrationTest.kt  # Safe watermark computation
```

**Structure Decision**: Extends Phase 1 structure with new `producer/`, `watermark/`, `otel/`, and `internal/HeaderCodec.kt` modules. Follows LLD §1 layout exactly. Integration tests in `src/integrationTest/` source set (existing Gradle config).

## Complexity Tracking

> No constitution violations — this section is empty.

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| (none) | — | — |
