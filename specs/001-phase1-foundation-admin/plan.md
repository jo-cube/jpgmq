# Implementation Plan: Phase 1 — Foundation & Admin Bootstrap Layer

**Branch**: `001-phase1-foundation-admin` | **Date**: 2026-05-01 | **Spec**: `specs/001-phase1-foundation-admin/spec.md`
**Input**: Feature specification from `/specs/001-phase1-foundation-admin/spec.md`

## Summary

Implement the foundational layer of the jpgmq library: project scaffolding (Gradle Kotlin DSL), Flyway-managed metadata schema (`pgmq_*` tables only), connection management (HikariCP pooled + pinned), internal utilities (Naming, PartitionSelector, AdvisoryLocks), and administrative operations (TopicAdmin: createTopic, createConsumerGroup). All code is synchronous raw JDBC in the `io.jpgmq` package. Integration tests use Docker Compose with PostgreSQL 17 Alpine on port 5433.

## Technical Context

**Language/Version**: Kotlin 2.0+ (JVM 17+)  
**Primary Dependencies**: HikariCP (connection pooling), Flyway (metadata migrations), raw JDBC, Guava (Murmur3 hashing), SLF4J (logging), OpenTelemetry SDK (accepted as dependency, no spans in Phase 1), Kotlin Coroutines (dependency only, not exercised in Phase 1)
**Storage**: PostgreSQL 17 Alpine (single node)  
**Testing**: JUnit 5 + MockK (unit), JUnit 5 + Docker Compose (integration, `@Tag("integration")`)  
**Target Platform**: JVM (library artifact, no standalone process)  
**Project Type**: Library (embedded dependency)  
**Performance Goals**: Bootstrap < 5s, topic creation < 2s, 10 concurrent instances bootstrapping without error  
**Constraints**: Single-node Postgres only; caller provides raw (unpooled) DataSource; no auto-creation of topics/groups  
**Scale/Scope**: Multi-instance concurrent access to shared Postgres; up to 256 partitions per topic

## Constitution Check

*GATE: Must pass before Phase 0 research. Re-check after Phase 1 design.*

| # | Principle | Phase 1 Compliance | Status |
|---|-----------|-------------------|--------|
| I | Source Code and Tests Are Authoritative | Current implementation and tests define runtime behavior; LLD/HLD/PRD are updated when confirmed stale. | PASS |
| II | Library, Not Broker | No standalone process, no network listener. All coordination via shared DB | PASS |
| III | Explicit Creation | Topics and consumer groups created explicitly via TopicAdmin methods | PASS |
| IV | Flyway Scope Boundary | Only `V1__create_metadata_tables.sql` in Flyway. Topic DDL via TopicAdmin with IF NOT EXISTS | PASS |
| V | Blocking Advisory Locks for DDL | Topic creation uses `pg_advisory_lock` (blocking, class=1). Never `pg_try_advisory_lock` | PASS |
| VI | Session-Scoped Locks on Pinned Connections | ConnectionManager separates pooled (HikariCP) from pinned (direct DataSource). Pinned never returned to pool | PASS |
| VII | Sequence Calls Outside Transactions | N/A — no producer in Phase 1 (principle acknowledged, not exercised) | N/A |
| VIII | Inflight Watermark Protocol | N/A — no producer in Phase 1 | N/A |
| IX | Sequence `is_called` Awareness | Consumer group LATEST initialization reads `last_value` and `is_called` per LLD §4 | PASS |
| X | Monotonic Offset Commits | N/A — no consumer in Phase 1 | N/A |
| XI | Inline Compaction | N/A — no producer in Phase 1 | N/A |
| XII | Retention Job Ownership | N/A — no retention in Phase 1 | N/A |
| XIII | OpenTelemetry Context Propagation | N/A — OTel accepted as dep, no spans emitted in Phase 1 | N/A |
| XIV | No Hidden Concurrency | Phase 1 is fully synchronous. No threads/coroutines started | PASS |
| XV | Docker Compose for Integration Tests | Docker Compose with Postgres 17 Alpine on port 5433. No Testcontainers | PASS |
| XVI | Test-First Development | Tests written alongside/before implementation per phase boundaries | PASS |
| XVII | v1 Scope Discipline | No out-of-scope features implemented or stubbed | PASS |

**Gate result: ALL PASS — no violations, no justification needed.**

## Project Structure

### Documentation (this feature)

```text
specs/001-phase1-foundation-admin/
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
│   │       ├── JpgmqClient.kt              # Entry point / Builder
│   │       ├── admin/
│   │       │   ├── TopicAdmin.kt            # createTopic, createConsumerGroup
│   │       │   ├── TopicConfig.kt           # TopicConfig + TopicCreateResult
│   │       │   └── ConsumerGroupConfig.kt   # ConsumerGroupConfig + ConsumerGroupCreateResult
│   │       ├── connection/
│   │       │   └── ConnectionManager.kt     # Pooled + Pinned connections
│   │       └── internal/
│   │           ├── AdvisoryLocks.kt         # Lock key helpers + Connection extensions
│   │           ├── Naming.kt                # Table/sequence/index name generation
│   │           └── PartitionSelector.kt     # Murmur3 partition selection
│   └── resources/
│       └── db/migration/
│           └── V1__create_metadata_tables.sql
├── test/
│   └── kotlin/
│       └── io/jpgmq/
│           ├── connection/
│           │   └── ConnectionManagerTest.kt     # Unit tests (mock DataSource)
│           └── internal/
│               ├── AdvisoryLocksTest.kt         # Unit tests
│               ├── NamingTest.kt                # Unit tests
│               └── PartitionSelectorTest.kt     # Unit tests
└── integrationTest/
    └── kotlin/
        └── io/jpgmq/
            ├── JpgmqClientIntegrationTest.kt                # Bootstrap integration tests
            ├── ConcurrencyIntegrationTest.kt                # Concurrent bootstrap + topic creation
            ├── admin/
            │   ├── TopicAdminIntegrationTest.kt             # Topic creation integration tests
            │   └── TopicAdminConsumerGroupIntegrationTest.kt # Consumer group integration tests
            └── connection/
                └── ConnectionManagerIntegrationTest.kt      # Connection lifecycle integration tests
```

**Structure Decision**: Single Gradle module, standard `src/main` + `src/test` layout with a custom `integrationTest` source set for Docker-dependent tests. Follows LLD §1 project structure exactly for Phase 1-relevant files only.

## Complexity Tracking

> No constitution violations — this section is empty.

| Violation | Why Needed | Simpler Alternative Rejected Because |
|-----------|------------|-------------------------------------|
| (none) | — | — |
