# Implementation Plan: Retention, OTel, Lifecycle & E2E Validation

**Branch**: `004-retention-otel-lifecycle` | **Date**: 2026-05-17 | **Spec**: `specs/004-retention-otel-lifecycle/spec.md`
**Input**: Feature specification from `/specs/004-retention-otel-lifecycle/spec.md`

## Summary

Implement the retention subsystem (partition-local background job with advisory lock election, time-based record expiry, tombstone-only expiry for compacted topics, inflight GC), enhance OpenTelemetry instrumentation (producer spans, consumer child spans, retention metrics, attribute enrichment), harden lifecycle semantics (graceful consumer shutdown with lock release, BatchAccumulator drain, JpgmqClient scope cancellation), and validate the complete system via end-to-end tests (producer-consumer ordering, compaction visibility, rebalance after crash, distributed trace linkage). Builds on the existing admin/producer/watermark/consumer/rebalance foundation (Phases 1–3). Preserves all documented invariants: advisory lock class=4 for retention election, `pg_try_advisory_lock` for non-blocking election, pinned connections for lock ownership, 30s hardcoded inflight GC threshold, and `_otel_` prefix propagation.

## Technical Context

**Language/Version**: Kotlin 2.0.21 (JVM 17)  
**Primary Dependencies**: HikariCP 5.1.0 (pooled connections), raw JDBC (pinned connections + retention/fetch hot paths), Kotlin Coroutines 1.9.0 (retention loop, heartbeat, poll timeout), OpenTelemetry SDK 1.38.0 (producer/consumer spans, metrics, trace context propagation), PostgreSQL JDBC 42.7.4, JDBI 3.45.4 (general queries), Flyway 10.21.0 (metadata-only migrations), SLF4J 2.0.16, MockK 1.13.13 (unit test mocks), OpenTelemetry SDK Testing (in-memory exporter for test assertions)  
**Storage**: PostgreSQL 17 Alpine (single node, Docker Compose for tests). Metadata tables (`pgmq_topics`, `pgmq_partitions`, `pgmq_consumer_groups`, `pgmq_offsets`, `pgmq_group_members`, `pgmq_partition_assignments`, `pgmq_inflight_offsets`) already exist from V1+V2 migrations.  
**Testing**: JUnit 5 + MockK (unit tests for `RetentionJob` logic, `Instrumentation` span creation), JUnit 5 + Docker Compose (integration: `@Tag("integration")`, separate `integrationTest` source set), OpenTelemetry SDK Testing (in-memory span/metric exporters for asserting trace linkage and metric recording)  
**Target Platform**: JVM (embedded library — no standalone process)  
**Project Type**: Library (embedded dependency, no network surface)  
**Performance Goals**: Retention job deletes expired records within one interval cycle (default 60s); inflight GC clears stale markers within ~90s worst case (30s threshold + 60s interval); E2E test: 1000 records produced and consumed in order within 10 seconds  
**Constraints**: Retention job uses `pg_try_advisory_lock` (non-blocking, class=4) — NOT `pg_advisory_lock`; retention runs on the consumer's pinned connection; inflight GC threshold (30s) is hardcoded and not configurable; `_otel_` header stripping must happen before ConsumerRecord delivery; no-op OTel must not throw or degrade  
**Scale/Scope**: Up to 256 partitions per topic; one retention job per assigned partition per consumer; retention deletes are unbounded per pass (no batch limit in v1)

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| # | Principle | Phase 4 Compliance | Status |
|---|-----------|-------------------|--------|
| I | LLD as Authoritative Spec | All implementations follow LLD §9 (RetentionJob), §10 (OTel Instrumentation), §11 (JpgmqClient lifecycle). API signatures, SQL, and behaviour match LLD exactly. | PASS |
| II | Library, Not Broker | No standalone process. RetentionJob is started by ConsumerImpl as a coroutine in the caller-provided scope. No network listener. All coordination via shared Postgres. | PASS |
| III | Explicit Creation | No change. Retention and OTel enhancements do not introduce auto-creation. Topics/groups must still be created explicitly before use. | PASS |
| IV | Flyway Scope Boundary | No new Flyway migrations needed. All metadata tables exist. RetentionJob operates on dynamically-created topic partition tables. | PASS |
| V | Blocking Advisory Locks for DDL and Rebalance | N/A for retention. Retention uses `pg_try_advisory_lock` (non-blocking, class=4) for election — this is correct per LLD. Rebalance/DDL blocking locks unchanged. | PASS |
| VI | Session-Scoped Locks on Pinned Connections | RetentionJob holds class-4 lock on the consumer's pinned connection. Lock released when consumer is revoked from partition (connection closed or explicit unlock). | PASS |
| VII | Sequence Calls Outside Transactions | N/A — retention does not call nextval. Producer unchanged. | N/A |
| VIII | Inflight Watermark Protocol | Inflight GC in RetentionJob deletes markers older than 30s — exactly as specified. Does not interfere with the producer's INSERT/DELETE protocol. | PASS |
| IX | Sequence `is_called` Awareness | N/A — no group creation changes. | N/A |
| X | Monotonic Offset Commits | N/A — no offset commit changes. | N/A |
| XI | Inline Compaction | RetentionJob only deletes tombstones (value IS NULL) for compacted topics. Non-tombstone compaction remains inline in the producer transaction. | PASS |
| XII | Retention Job Ownership | RetentionJob started by consumer assigned to partition. Election via class-4 `pg_try_advisory_lock`. Not a global thread. | PASS |
| XIII | OpenTelemetry Context Propagation | Producer injects context with `_otel_` prefix. Consumer extracts and creates child `jpgmq.consume` span. `_otel_` keys stripped from ConsumerRecord headers before delivery. | PASS |
| XIV | No Hidden Concurrency | RetentionJob coroutine runs in the caller-provided CoroutineScope. Scope cancellation stops retention loop. Consumer.close() ensures retention coroutine is cancelled before returning. | PASS |
| XV | Docker Compose for Integration Tests | All integration and E2E tests use Docker Compose Postgres 17 Alpine on port 5433. No Testcontainers. | PASS |
| XVI | Test-First Development | Tests for retention, OTel spans/metrics, graceful shutdown, and E2E scenarios written alongside/before implementation. | PASS |
| XVII | v1 Scope Discipline | No exactly-once, no multi-topic consumers, no DLQ, no distributed Postgres. Single topic per consumer instance. | PASS |

**Gate result: ALL PASS — no violations.**

## Project Structure

### Documentation (this feature)

```text
specs/004-retention-otel-lifecycle/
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
│   │       ├── JpgmqClient.kt              # Modified: retentionIntervalMs builder, close() ordering
│   │       ├── admin/                       # Existing (Phase 1) — unchanged
│   │       ├── producer/
│   │       │   ├── Producer.kt             # Existing — unchanged
│   │       │   ├── ProducerImpl.kt         # Modified: OTel span wrapping send/produceBatch
│   │       │   ├── ProducerRecord.kt       # Existing — unchanged
│   │       │   ├── RecordAddress.kt        # Existing — unchanged
│   │       │   └── BatchAccumulator.kt     # Existing — close() semantics already correct
│   │       ├── consumer/
│   │       │   ├── Consumer.kt             # Existing — unchanged
│   │       │   ├── ConsumerImpl.kt         # Modified: starts RetentionJob per partition, OTel span, close()
│   │       │   ├── ConsumerConfig.kt       # Existing — unchanged
│   │       │   ├── ConsumerRecord.kt       # Existing — unchanged
│   │       │   ├── PartitionFetcher.kt     # Modified: OTel child span creation on fetch, _otel_ stripping
│   │       │   └── OffsetStore.kt          # Existing — unchanged
│   │       ├── rebalance/
│   │       │   ├── RebalanceCoordinator.kt # Modified: RebalanceListener interface, internal set on status
│   │       │   ├── MembershipHeartbeat.kt  # Existing — unchanged
│   │       │   └── StickyRoundRobin.kt     # Existing — unchanged
│   │       ├── retention/
│   │       │   └── RetentionJob.kt         # NEW: retention loop, record expiry, inflight GC
│   │       ├── watermark/
│   │       │   └── WatermarkTracker.kt     # Existing — unchanged
│   │       ├── otel/
│   │       │   └── Instrumentation.kt      # Modified: add tracer, consumer span helpers, retention metric
│   │       ├── connection/
│   │       │   └── ConnectionManager.kt    # Existing — unchanged
│   │       └── internal/
│   │           ├── AdvisoryLocks.kt        # Existing — unchanged (RETENTION class=4 and retentionKey() already present)
│   │           ├── Naming.kt               # Existing — unchanged
│   │           ├── PartitionSelector.kt    # Existing — unchanged
│   │           └── HeaderCodec.kt          # Existing — unchanged
│   └── resources/
│       └── db/migration/
│           ├── V1__create_metadata_tables.sql  # Existing — unchanged
│           └── V2__add_rebalance_epoch.sql     # Existing — unchanged
├── test/
│   └── kotlin/
│       └── io/jpgmq/
│           ├── retention/
│           │   └── RetentionJobTest.kt      # NEW: unit test — SQL generation, interval, GC logic
│           ├── otel/
│           │   └── InstrumentationTest.kt   # NEW: unit test — span creation, attribute correctness
│           ├── consumer/                    # Existing unit tests — unchanged
│           ├── rebalance/                   # Existing unit tests — unchanged
│           ├── producer/                    # Existing unit tests — unchanged
│           └── internal/                    # Existing unit tests — unchanged
└── integrationTest/
    └── kotlin/
        └── io/jpgmq/
            ├── retention/
            │   └── RetentionJobIntegrationTest.kt    # NEW: retention expiry, tombstone, inflight GC, election
            ├── consumer/
            │   └── ConsumerIntegrationTest.kt        # Existing — may add shutdown assertions
            ├── otel/
            │   └── OTelIntegrationTest.kt            # NEW: span linkage, metric recording with real DB
            └── e2e/
                ├── ProducerConsumerE2ETest.kt        # NEW: produce N → consume all → verify order
                ├── CompactionE2ETest.kt              # NEW: produce versions → verify latest only
                ├── RebalanceE2ETest.kt               # NEW: 3 consumers, crash, verify reassignment
                └── DistributedTracingE2ETest.kt      # NEW: trace ID propagation end-to-end
```

**Structure Decision**: Extends existing Phase 1-3 structure. New package: `retention/` (1 file). Modified packages: `otel/` (enhanced Instrumentation), `consumer/` (RetentionJob lifecycle integration, connection-drop hardening), `producer/` (OTel span wrapping + attribute enrichment), `rebalance/` (RebalanceListener interface, internal status setter). New test packages: `retention/`, `otel/`, `e2e/`. No new Flyway migrations.

## Complexity Tracking

> No constitution violations — this section is empty.

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| (none) | — | — |
