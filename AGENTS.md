# AGENTS.md

## What this is

jpgmq is a **Kotlin library** (not a standalone service) that implements Kafka-compatible messaging semantics on top of PostgreSQL 17. It is embedded as a dependency — there is no broker process. All coordination between instances happens via the shared Postgres database (advisory locks, heartbeat rows, partition assignments).

## Status

The library is **fully implemented** through Phase 4 (Retention, OTel, Lifecycle & E2E Validation). All source code exists under `src/main/kotlin/io/jpgmq/`. Design documents live in `docs/PRD.md`, `docs/HLD.md`, `docs/LLD.md`. Implementation specs for each phase live under `specs/`. **Treat the LLD as the authoritative design spec; the source code is the authoritative implementation.**

## Build & toolchain

- Language: Kotlin, targeting JVM
- Build system: Gradle (Kotlin DSL — `build.gradle.kts`)
- Package: `io.jpgmq`
- Entry point: `JpgmqClient` (builder pattern)
- SQL access: JDBI 3 for general queries; raw JDBC for the hot consumer fetch path
- Connection pooling: HikariCP
- Schema management: Flyway (migrations in `src/main/resources/db/migration/`)
- Async: Kotlin Coroutines + Flow
- Hashing: Guava Murmur3 for partition selection
- Observability: OpenTelemetry Java SDK (metrics + tracing), SLF4J for logging
- Database: PostgreSQL 17 Alpine only

## Project structure

```
src/main/kotlin/io/jpgmq/
  JpgmqClient.kt          # entry point / builder
  admin/                   # TopicAdmin (DDL, topic/group creation)
  producer/                # Producer, ProducerRecord, BatchAccumulator
  consumer/                # Consumer, ConsumerRecord, PartitionFetcher, OffsetStore
  rebalance/               # RebalanceCoordinator, MembershipHeartbeat, MemberStatus
  watermark/               # WatermarkTracker
  retention/               # RetentionJob
  connection/              # ConnectionManager (pooled + pinned connections)
  otel/                    # Instrumentation (OTel spans, metrics, context propagation)
  internal/                # AdvisoryLocks, Naming, PartitionSelector, HeaderCodec
```

## Testing

- **Integration tests require Docker Compose** (Postgres 17 Alpine). Not Testcontainers.
- Docker config lives in `docker/docker-compose.yml`; Postgres exposed on **port 5433**.
- Test JDBC URL: `jdbc:postgresql://localhost:5433/jpgmq_test` (user: `jpgmq`, pass: `jpgmq`)
- Start env: `scripts/test-up.sh` — stops with `scripts/test-down.sh`
- Integration tests tagged `@Tag("integration")` and run via `./gradlew integrationTest` (separate from default `test` task)
- Unit tests (no Docker): `./gradlew test`
- Each integration test creates a topic with a UUID suffix to avoid state bleed.

## Key design decisions an agent might get wrong

- **Topic DDL is NOT managed by Flyway.** Only the `pgmq_*` metadata tables are Flyway-managed. Topic tables are created dynamically by `TopicAdmin` using `IF NOT EXISTS`, guarded by blocking advisory locks.
- **Topic creation uses `pg_advisory_lock` (blocking), not `pg_try_advisory_lock`.** Concurrent callers wait rather than fail. This ensures idempotency even under concurrent multi-instance startup.
- **Consumers hold pinned connections** for the lifetime of their partition advisory locks. These must NOT be returned to the HikariCP pool — the session-scoped advisory lock would be released.
- **`nextval` is called outside the transaction** (intentionally). Offset gaps from rollbacks are expected and documented.
- **Inflight watermark pattern:** Producers INSERT into `pgmq_inflight_offsets` with auto-commit (immediately visible to other sessions) BEFORE the main produce transaction. The inflight DELETE happens INSIDE the main transaction, so it disappears atomically on commit. On rollback, the stale marker remains until GC (eligible after 30s, actual cleanup depends on retention job interval — worst case ~90s with defaults). Consumers never read past `MIN(inflight offset) - 1`.
- **Topics and consumer groups must be explicitly created** via `createTopic()` / `createConsumerGroup()` before use. There is no auto-creation on first produce/consume.
- **Initial offset for 'latest' groups** accounts for PostgreSQL sequence `is_called` state. For unused sequences (empty partitions), committed_offset = `last_value - 1` so the first record produced is visible.
- **Retention jobs are started by the consumer** assigned to a given partition, elected via advisory lock (class=4).
- **Inline compaction:** For compacted topics, the DELETE of superseded records happens inside the producer's transaction, not in a background job. The retention job only handles tombstone expiry.
- **Advisory lock key space** uses two-argument form `pg_advisory_lock(class, id)` with class constants 1–4 to namespace lock types.
- **OTel trace context** is stored in the `headers` JSONB column with `_otel_` prefix keys. Consumer spans are children of producer spans.
- **Rebalance delay:** On join, the consumer waits `rebalance_delay_ms` (default 500ms) before triggering rebalance to batch concurrent joiners into one round.
- **Rebalance epoch-polling:** Non-coordinator members detect assignment changes by comparing their local `rebalance_epoch` with the DB value during heartbeat cycles. This ensures ALL members converge on new assignments within one heartbeat interval.
- **Stale member deletion never self-evicts.** The DELETE always excludes the current member's `member_id`.
- **Offset commits are monotonically non-decreasing.** Committing an offset <= the current committed offset is a silent no-op, not an error.
- **BatchAccumulator.close() is graceful.** It stops accepting new records, flushes remaining buffered records, and waits for completion before returning.

## Style conventions

- Topic names must match `[a-z0-9_]+` (enforced by `Naming.validateTopicName`)
- Table/sequence naming: `topic_{name}`, `topic_{name}_p{n}`, `topic_{name}_p{n}_offset_seq`
- All DDL is idempotent (`IF NOT EXISTS` / `ON CONFLICT DO NOTHING`)
- The library must not start threads/coroutines without caller awareness; a default `CoroutineScope` is provided but callers may supply their own

<!-- SPECKIT START -->
For additional context about technologies to be used, project structure,
shell commands, and other important information, read the current plan at
`specs/004-retention-otel-lifecycle/plan.md`
<!-- SPECKIT END -->
