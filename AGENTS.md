# AGENTS.md

## What this is

jpgmq is a **Kotlin library** (not a standalone service) that implements Kafka-compatible messaging semantics on top of PostgreSQL 17. It is embedded as a dependency — there is no broker process. All coordination between instances happens via the shared Postgres database (advisory locks, heartbeat rows, partition assignments).

## Status

The repo currently has only design documents (`docs/PRD.md`, `docs/HLD.md`, `docs/LLD.md`) and no source code. The LLD contains the full intended project structure, API signatures, SQL schemas, and test architecture. **Treat the LLD as the authoritative implementation spec.**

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

## Project structure (target)

```
src/main/kotlin/io/jpgmq/
  JpgmqClient.kt          # entry point / builder
  admin/                   # TopicAdmin (DDL, topic/group creation)
  producer/                # Producer, ProducerRecord, BatchAccumulator
  consumer/                # Consumer, ConsumerRecord, PartitionFetcher, OffsetStore
  rebalance/               # RebalanceCoordinator, MembershipHeartbeat
  watermark/               # WatermarkTracker
  retention/               # RetentionJob
  connection/              # ConnectionManager (pooled + pinned connections)
  otel/                    # Instrumentation (OTel spans, metrics, context propagation)
  internal/                # AdvisoryLocks, Naming, PartitionSelector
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

- **Topic DDL is NOT managed by Flyway.** Only the `pgmq_*` metadata tables are Flyway-managed. Topic tables are created dynamically by `TopicAdmin` using `IF NOT EXISTS`, guarded by advisory locks.
- **Consumers hold pinned connections** for the lifetime of their partition advisory locks. These must NOT be returned to the HikariCP pool — the session-scoped advisory lock would be released.
- **`nextval` is called outside the transaction** (intentionally). Offset gaps from rollbacks are expected and documented.
- **Inflight watermark pattern:** Producers INSERT into `pgmq_inflight_offsets` before inserting the record and DELETE it after commit — all within the same transaction. Consumers never read past `MIN(inflight offset) - 1`.
- **Inline compaction:** For compacted topics, the DELETE of superseded records happens inside the producer's transaction, not in a background job. The retention job only handles tombstone expiry.
- **Advisory lock key space** uses two-argument form `pg_try_advisory_lock(class, id)` with class constants 1–4 to namespace lock types.
- **OTel trace context** is stored in the `headers` JSONB column with `_otel_` prefix keys. Consumer spans are children of producer spans.
- **Rebalance delay:** On join, the consumer waits `rebalance_delay_ms` (default 500ms) before triggering rebalance to batch concurrent joiners into one round.

## Style conventions

- Topic names must match `[a-z0-9_]+` (enforced by `Naming.validateTopicName`)
- Table/sequence naming: `topic_{name}`, `topic_{name}_p{n}`, `topic_{name}_p{n}_offset_seq`
- All DDL is idempotent (`IF NOT EXISTS` / `ON CONFLICT DO NOTHING`)
- The library must not start threads/coroutines without caller awareness; a default `CoroutineScope` is provided but callers may supply their own
