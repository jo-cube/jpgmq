<!--
SYNC IMPACT REPORT
==================
Version change: 0.0.0 → 1.0.0 (initial adoption)
Modified principles: N/A (first version)
Added sections:
  - Core Principles (17 principles)
  - Scope Boundaries (v1 non-goals)
  - Development Workflow (testing, infra, phasing)
  - Governance
Removed sections: N/A
Templates requiring updates:
  - .specify/templates/plan-template.md ✅ no changes needed (Constitution Check section is generic)
  - .specify/templates/spec-template.md ✅ no changes needed (generic structure)
  - .specify/templates/tasks-template.md ✅ no changes needed (phase structure compatible)
Follow-up TODOs: None
-->

# jpgmq Constitution

## Core Principles

### I. LLD as Authoritative Spec

`docs/LLD.md` is the single source of truth for implementation details.
When conflicts arise between any other document (PRD, HLD, inline comments,
or conversation context) and the LLD, the LLD wins. Changes to behaviour
MUST be reflected in the LLD before or alongside code changes.

### II. Library, Not Broker

jpgmq is an embedded Kotlin/JVM library. There is no standalone process,
no network listener, no deployment artifact. All coordination between
instances happens exclusively through the shared PostgreSQL 17 database.
Code MUST NOT assume a singleton runtime or exclusive DB access.

### III. Explicit Creation

Topics and consumer groups MUST be created explicitly via `TopicAdmin`
before use. There is no auto-creation on first produce or consume call.
Any code path that implicitly creates topics or groups violates this
principle and MUST be rejected.

### IV. Flyway Scope Boundary

Flyway manages ONLY the `pgmq_*` metadata tables (migrations
`V1__create_metadata_tables.sql`, `V2__add_rebalance_epoch.sql`). Topic tables, partition tables,
sequences, and indexes are created dynamically by `TopicAdmin` using
idempotent DDL (`IF NOT EXISTS`) and MUST NEVER appear in Flyway
migrations.

### V. Blocking Advisory Locks for DDL and Rebalance

Topic creation and rebalance coordination MUST use `pg_advisory_lock`
(blocking), never `pg_try_advisory_lock`. Concurrent callers wait rather
than fail. This guarantees idempotency under concurrent multi-instance
startup and prevents split-brain during rebalance.

### VI. Session-Scoped Locks on Pinned Connections

Consumer partition ownership and retention job election rely on
session-scoped advisory locks held on dedicated (pinned) connections.
These connections MUST NEVER be returned to the HikariCP pool. Returning
a pinned connection would silently release the advisory lock and break
partition exclusivity guarantees.

### VII. Sequence Calls Outside Transactions

`nextval` for offset sequences is intentionally called outside the main
produce transaction. This means offset gaps from rollbacks are expected
and documented. Code MUST NOT wrap `nextval` inside the produce
transaction or attempt to eliminate gaps.

### VIII. Inflight Watermark Protocol

Producers INSERT into `pgmq_inflight_offsets` with auto-commit
(immediately visible) BEFORE the main produce transaction begins. The
corresponding DELETE happens INSIDE the main transaction, so the marker
disappears atomically on commit. On rollback, stale markers remain until
GC (eligible after 30s). Consumers MUST NOT read past
`MIN(inflight_offset) - 1` for a partition.

### IX. Sequence `is_called` Awareness

When initializing a consumer group with `latest` policy, committed
offsets MUST account for PostgreSQL sequence `is_called` semantics. For
unused sequences (empty partitions), `committed_offset = last_value - 1`
so the first record produced after group creation is visible.

### X. Monotonic Offset Commits

Offset commits are monotonically non-decreasing. Committing an offset
<= the current committed offset is a silent no-op, never an error. Code
MUST NOT raise exceptions or log warnings for backward/equal commits.

### XI. Inline Compaction

For compacted topics, deletion of superseded records happens inside the
producer's transaction, not in a background job. The retention job is
responsible ONLY for expiring tombstones past their retention period.
This ensures read consistency within the producer's transaction boundary.

### XII. Retention Job Ownership

Retention jobs are started by the consumer assigned to the relevant
partition. Election uses a class-4 advisory lock. Retention is NOT a
global background thread — it is partition-local and consumer-driven.

### XIII. OpenTelemetry Context Propagation

Trace context is stored in the `headers` JSONB column using reserved
`_otel_` prefix keys. Consumer spans are children of producer spans.
Headers with the `_otel_` prefix MUST be stripped before exposing the
headers map to application code via `ConsumerRecord`.

### XIV. No Hidden Concurrency

The library MUST NOT start threads or coroutines without caller
awareness. All background work (heartbeat, retention, batch flushing)
MUST run in the caller-provided `CoroutineScope` or the documented
default scope. Scope cancellation MUST cleanly shut down all library
work.

### XV. Docker Compose for Integration Tests

Integration tests MUST use Docker Compose with PostgreSQL 17 Alpine
exposed on port 5433 (JDBC URL: `jdbc:postgresql://localhost:5433/
jpgmq_test`). Testcontainers is explicitly prohibited. The compose
environment is managed via `scripts/test-up.sh` and
`scripts/test-down.sh`.

### XVI. Test-First Development

Every implementation phase MUST be developed test-first or
test-alongside-code. Tests are written and verified to fail (or be
absent) before implementation proceeds. Phase boundaries defined in task
plans MUST be respected strictly — do not implement Phase N+1 code
before Phase N tests pass.

### XVII. v1 Scope Discipline

The following features are explicitly out of scope for v1 and MUST NOT
be implemented, stubbed, or designed-for prematurely:

- Exactly-once delivery semantics
- Multi-topic consumers (single consumer subscribing to multiple topics)
- Dead-letter queue or retry framework
- Multi-node / distributed PostgreSQL support
- Kafka wire protocol compatibility

## Scope Boundaries

jpgmq v1 targets single-node PostgreSQL 17 deployments. The library
provides:

- Partitioned, ordered, durable message queues
- Consumer group semantics with rebalance
- Manual offset commits
- Compacted and non-compacted topics with configurable retention
- OpenTelemetry integration for distributed tracing and metrics
- Flyway-managed metadata schema

The library does NOT provide:

- Network protocol or RPC surface
- Admin CLI or management UI
- Schema registry or serialization enforcement
- Automatic failover or replication awareness
- Rolling upgrade guarantees between library versions

## Development Workflow

### Technology Stack

| Concern | Choice |
|---------|--------|
| Language | Kotlin (JVM) |
| Build | Gradle (Kotlin DSL) |
| SQL access | JDBI 3 (general); raw JDBC (hot consumer path) |
| Connection pool | HikariCP |
| Schema migrations | Flyway |
| Async | Kotlin Coroutines + Flow |
| Hashing | Guava Murmur3 |
| Observability | OpenTelemetry Java SDK + SLF4J |
| Database | PostgreSQL 17 Alpine |
| Test infra | Docker Compose (port 5433) |

### Testing Discipline

- Unit tests (`./gradlew test`): No Docker required. Pure logic tests
  for `PartitionSelector`, `Naming`, `BatchAccumulator`, `OffsetStore`.
- Integration tests (`./gradlew integrationTest`): Require Docker
  Compose. Tagged `@Tag("integration")`. Each test creates a topic with
  a UUID suffix to avoid state bleed.
- E2E tests: Multi-component scenarios (produce→consume, rebalance,
  compaction, tracing) that exercise the full library stack.

### Phase Boundaries

Implementation MUST proceed in ordered phases as defined in task plans.
A phase is considered complete when all its tests pass and the
checkpoint criteria are met. Starting work on a subsequent phase before
the current phase checkpoint passes is a constitution violation.

## Governance

This constitution supersedes all other development practices and
conventions for the jpgmq project. When in doubt, the constitution
governs.

### Amendment Procedure

1. Propose amendment with rationale in a dedicated commit or PR.
2. Update `docs/LLD.md` if the amendment affects implementation
   semantics.
3. Increment constitution version per semantic versioning:
   - MAJOR: Principle removal or backward-incompatible redefinition.
   - MINOR: New principle added or existing principle materially
     expanded.
   - PATCH: Clarification, typo fix, or non-semantic refinement.
4. Update `LAST_AMENDED_DATE` to the date of merge.

### Compliance

- All code changes MUST be verified against applicable principles before
  merge.
- Complexity beyond what the LLD prescribes MUST be justified in the PR
  description with reference to a specific principle or documented
  rationale.
- Runtime development guidance is maintained in `AGENTS.md` and MUST
  remain consistent with this constitution.

**Version**: 1.0.0 | **Ratified**: 2026-04-30 | **Last Amended**: 2026-05-01
