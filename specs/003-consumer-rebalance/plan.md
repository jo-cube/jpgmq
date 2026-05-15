# Implementation Plan: Consumer Polling & Rebalance

**Branch**: `003-consumer-rebalance` | **Date**: 2026-05-15 | **Spec**: `specs/003-consumer-rebalance/spec.md`
**Input**: Feature specification from `/specs/003-consumer-rebalance/spec.md`

## Summary

Implement the consumer subsystem: partition-fetching via raw JDBC on pinned connections, offset commit with monotonicity enforcement, consumer-group membership with heartbeats, session-scoped advisory lock ownership, rebalance coordination (sticky round-robin), and epoch-based assignment propagation. Builds on the existing admin/producer/watermark foundation (Phase 1 + Phase 2). Preserves all documented invariants: blocking advisory locks for rebalance serialization, pinned connections for partition ownership, monotonic offset commits, latest-initialization with sequence `is_called` awareness, and epoch-polling convergence.

## Technical Context

**Language/Version**: Kotlin 2.0.21 (JVM 17)  
**Primary Dependencies**: HikariCP 5.1.0 (pooled connections), raw JDBC (pinned connections + hot fetch path), Kotlin Coroutines 1.9.0 (heartbeat loop, poll timeout), OpenTelemetry SDK 1.38.0 (consumer lag metrics, trace context extraction), PostgreSQL JDBC 42.7.4, SLF4J 2.0.16, MockK 1.13.13 (unit test mocks)  
**Storage**: PostgreSQL 17 Alpine (single node, Docker Compose for tests). Metadata tables (`pgmq_group_members`, `pgmq_partition_assignments`, `pgmq_offsets`, `pgmq_inflight_offsets`) already exist from V1 migration.  
**Testing**: JUnit 5 + MockK (unit tests for `StickyRoundRobin`, `OffsetStore` monotonicity, `ConsumerRecord` OTel stripping), JUnit 5 + Docker Compose (integration: `@Tag("integration")`, separate `integrationTest` source set)  
**Target Platform**: JVM (embedded library — no standalone process)  
**Project Type**: Library (embedded dependency, no network surface)  
**Performance Goals**: 10,000 records polled and committed in under 5 seconds (SC-001); rebalance convergence within 2x heartbeat interval (SC-002); crash detection within sessionTimeoutMs + heartbeat interval (SC-003)  
**Constraints**: Raw JDBC on partition fetch hot path (no JDBI abstraction overhead); pinned connections never returned to pool; advisory locks are session-scoped; heartbeat and stale-member detection use server-side `now()` to avoid clock skew; rebalance serialized via blocking advisory lock (class=3)  
**Scale/Scope**: Up to 256 partitions per topic; multiple concurrent consumer instances per group; one pinned connection per assigned partition per consumer

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| # | Principle | Phase 3 Compliance | Status |
|---|-----------|-------------------|--------|
| I | LLD as Authoritative Spec | All implementations follow LLD §7 (Consumer), §8 (RebalanceCoordinator), §9 (RetentionJob reference only), §10 (OTel). API signatures match LLD exactly. | PASS |
| II | Library, Not Broker | No standalone process. Consumer is instantiated from `JpgmqClient.consumer()`. No network listener. All coordination via shared Postgres. | PASS |
| III | Explicit Creation | Consumer throws if group or topic doesn't exist. No auto-creation on consume. `createConsumerGroup()` must have been called first. | PASS |
| IV | Flyway Scope Boundary | No new Flyway migrations. All metadata tables (`pgmq_group_members`, `pgmq_partition_assignments`, `pgmq_offsets`) already exist from V1. | PASS |
| V | Blocking Advisory Locks for DDL and Rebalance | Rebalance uses `pg_advisory_lock(REBALANCE, key)` — blocking. Only one rebalance executes at a time per (group, topic). | PASS |
| VI | Session-Scoped Locks on Pinned Connections | Partition ownership uses `pg_try_advisory_lock(PARTITION_CONSUMER, key)` on pinned connections. Pinned connections NEVER returned to HikariCP pool. Closed on revocation or leave. | PASS |
| VII | Sequence Calls Outside Transactions | N/A — consumer does not call `nextval`. Relevant to producer only. | N/A |
| VIII | Inflight Watermark Protocol | Consumer uses `WatermarkTracker.safeWatermark()` to bound reads. Never reads past `MIN(inflight) - 1`. | PASS |
| IX | Sequence `is_called` Awareness | Consumer group initial offsets (set during `createConsumerGroup()` in Phase 1) already handle this. Consumer just reads `committed_offset` from `pgmq_offsets`. | PASS |
| X | Monotonic Offset Commits | `OffsetStore.commit()` uses `WHERE committed_offset <= ?` guard. Backward/equal commits are silent no-ops, never errors. | PASS |
| XI | Inline Compaction | N/A — compaction is producer-side. Consumer just reads whatever is visible. | N/A |
| XII | Retention Job Ownership | Explicitly out of scope for this phase (spec assumption). Consumer will NOT start retention jobs in this iteration. | DEFERRED (documented) |
| XIII | OpenTelemetry Context Propagation | `PartitionFetcher` calls `Instrumentation.extractTraceContext()` on fetch. `_otel_` prefix keys stripped before exposing headers to application code. `recordConsumerLag` called after each fetch. | PASS |
| XIV | No Hidden Concurrency | Heartbeat coroutine runs in caller-provided `CoroutineScope`. Consumer.close() cancels it deterministically. No hidden threads. | PASS |
| XV | Docker Compose for Integration Tests | All integration tests use Docker Compose Postgres 17 Alpine on port 5433. No Testcontainers. | PASS |
| XVI | Test-First Development | Tests for crash recovery, epoch convergence, monotonic commits, watermark-safe polling written alongside/before implementation. | PASS |
| XVII | v1 Scope Discipline | No exactly-once, no multi-topic consumers, no DLQ, no distributed Postgres. Single topic per consumer instance. | PASS |

**Gate result: ALL PASS — no violations. Retention job deferral is documented in spec assumptions.**

## Project Structure

### Documentation (this feature)

```text
specs/003-consumer-rebalance/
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
│   │       ├── JpgmqClient.kt              # Updated: consumer() factory method
│   │       ├── admin/                       # Existing (Phase 1)
│   │       ├── producer/                    # Existing (Phase 2)
│   │       ├── consumer/
│   │       │   ├── Consumer.kt              # Interface (poll, commit, commitAll, lag, assignedPartitions)
│   │       │   ├── ConsumerImpl.kt          # Orchestrates fetchers + rebalance + heartbeat
│   │       │   ├── ConsumerConfig.kt        # Configuration data class
│   │       │   ├── ConsumerRecord.kt        # Data class (_otel_ stripped)
│   │       │   ├── PartitionFetcher.kt      # Raw JDBC hot path on pinned connection
│   │       │   └── OffsetStore.kt           # Monotonic offset read/write
│   │       ├── rebalance/
│   │       │   ├── RebalanceCoordinator.kt  # Join, leave, sticky round-robin, epoch tracking
│   │       │   ├── MembershipHeartbeat.kt   # Background loop: heartbeat, epoch check, stale detection
│   │       │   └── StickyRoundRobin.kt      # Pure assignment algorithm (extracted for unit testing)
│   │       ├── watermark/
│   │       │   └── WatermarkTracker.kt      # Existing (Phase 2)
│   │       ├── otel/
│   │       │   └── Instrumentation.kt       # Existing (Phase 2) — extractTraceContext + recordConsumerLag
│   │       ├── connection/
│   │       │   └── ConnectionManager.kt     # Existing (Phase 1) — acquirePinnedConnection()
│   │       └── internal/
│   │           ├── AdvisoryLocks.kt         # Existing — partitionKey(), rebalanceKey()
│   │           ├── Naming.kt               # Existing
│   │           ├── PartitionSelector.kt     # Existing (Phase 1)
│   │           └── HeaderCodec.kt           # Existing (Phase 2)
│   └── resources/
│       └── db/migration/
│           └── V1__create_metadata_tables.sql  # Existing (unchanged)
├── test/
│   └── kotlin/
│       └── io/jpgmq/
│           ├── consumer/
│           │   └── OffsetStoreTest.kt       # Unit: monotonicity, missing row error
│           ├── rebalance/
│           │   └── StickyRoundRobinTest.kt  # Unit: assignment algorithm
│           └── internal/                    # Existing unit tests
└── integrationTest/
    └── kotlin/
        └── io/jpgmq/
            ├── consumer/
            │   └── ConsumerIntegrationTest.kt       # Poll, commit, resume, lag, timeout
            ├── rebalance/
            │   └── RebalanceCoordinatorIntegrationTest.kt  # Join, rebalance, leave, crash, epoch
            └── e2e/
                ├── ProducerConsumerE2ETest.kt        # Produce N → consume all → verify order
                └── RebalanceE2ETest.kt              # Multi-consumer, crash recovery, epoch convergence
```

**Structure Decision**: Extends existing Phase 1/2 structure per LLD §1. New packages: `consumer/` (6 files), `rebalance/` (3 files). Existing packages unchanged. `StickyRoundRobin` extracted as separate file for pure-logic unit testing.

## Complexity Tracking

> No constitution violations — this section is empty.

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| (none) | — | — |
