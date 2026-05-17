# AGENTS.md

Agent-facing reference for the jpgmq codebase. Treat the source code as authoritative; this file summarizes structure, conventions, and traps.

## What this is

jpgmq is a **Kotlin library** (not a service) implementing Kafka-compatible messaging on PostgreSQL 17. It is embedded as a dependency. All coordination between instances happens via the shared Postgres database (advisory locks, heartbeat rows, partition assignments). There is no broker.

## Build & toolchain

| Aspect | Detail |
|--------|--------|
| Language | Kotlin 2.0, JVM 17 |
| Build | Gradle (Kotlin DSL) — `build.gradle.kts` |
| Package | `io.jpgmq` |
| Entry point | `JpgmqClient` (builder pattern) |
| SQL access | Raw JDBC for hot paths; JDBI 3 is a dependency but raw JDBC dominates |
| Connection pooling | HikariCP (managed internally by `ConnectionManager`) |
| Schema management | Flyway (metadata only — see invariants below) |
| Async | Kotlin Coroutines + Flow |
| Hashing | Guava Murmur3 for partition selection |
| Observability | OpenTelemetry Java SDK (metrics + tracing), SLF4J for logging |
| Database | PostgreSQL 17 Alpine (test env via Docker Compose) |

## Project layout

```
src/main/kotlin/io/jpgmq/
  JpgmqClient.kt              Builder pattern entry point
  admin/                       TopicAdmin, TopicConfig, ConsumerGroupConfig, InitialOffset
  producer/                    Producer (interface), ProducerImpl, ProducerRecord, RecordAddress, BatchAccumulator
  consumer/                    Consumer (interface), ConsumerImpl, ConsumerConfig, ConsumerRecord, PartitionFetcher, OffsetStore
  connection/                  ConnectionManager (pooled via HikariCP + pinned via raw DataSource)
  rebalance/                   RebalanceCoordinator, MembershipHeartbeat, MemberStatus, StickyRoundRobin
  watermark/                   WatermarkTracker
  retention/                   RetentionJob
  otel/                        Instrumentation (spans, metrics, OTel context propagation via headers)
  internal/                    AdvisoryLocks, Naming, PartitionSelector, HeaderCodec

src/main/resources/db/migration/
  V1__create_metadata_tables.sql    pgmq_topics, pgmq_consumer_groups, pgmq_group_members,
                                    pgmq_partition_assignments, pgmq_offsets, pgmq_inflight_offsets
  V2__add_rebalance_epoch.sql       Adds rebalance_epoch column to pgmq_consumer_groups

src/test/kotlin/io/jpgmq/          Unit tests (no Docker, no DB)
src/integrationTest/kotlin/io/jpgmq/  Integration tests (Docker Compose Postgres required)
```

## Testing

| Command | What it does | Requirements |
|---------|-------------|--------------|
| `./gradlew test` | Unit tests only | None |
| `./gradlew integrationTest` | Integration tests | Docker Compose running |
| `scripts/test-up.sh` | Start Postgres 17 on port 5433 | Docker |
| `scripts/test-down.sh` | Stop Postgres, remove volumes | Docker |

- Test JDBC URL: `jdbc:postgresql://localhost:5433/jpgmq_test` (user: `jpgmq`, pass: `jpgmq`)
- Integration tests are tagged `@Tag("integration")` and live in `src/integrationTest/`
- Each integration test creates topics with UUID suffixes to avoid state bleed
- Docker config: `docker/docker-compose.yml` (Postgres on port 5433, tmpfs for speed)

## Public API surface

```
JpgmqClient.Builder()
  .dataSource(ds)              // required, must be unpooled
  .maxPoolSize(10)             // optional
  .minIdle(2)                  // optional
  .connectionTimeoutMs(30000)  // optional
  .openTelemetry(otel)         // optional (noop default)
  .coroutineScope(scope)       // optional (SupervisorJob + Dispatchers.IO default)
  .retentionIntervalMs(60000)  // optional
  .build()                     // applies Flyway, returns JpgmqClient

JpgmqClient:
  .admin.createTopic(TopicConfig)            -> TopicCreateResult (Created | AlreadyExists)
  .admin.createConsumerGroup(ConsumerGroupConfig) -> ConsumerGroupCreateResult
  .producer()                                -> Producer
  .consumer(ConsumerConfig)                  -> Consumer  (suspend)
  .close()

Producer:
  .produce(topicName, ProducerRecord)        -> RecordAddress  (suspend)
  .produceBatch(topicName, List<ProducerRecord>) -> List<RecordAddress>  (suspend)

Consumer:
  .poll()                      -> List<ConsumerRecord>  (suspend)
  .commit(partitionNum, offset)              (suspend)
  .commitAll(Map<Int, Long>)                 (suspend)
  .lag()                       -> Map<Int, Long>  (suspend)
  .assignedPartitions()        -> Set<Int>
  .close()
```

## Critical invariants — things agents get wrong

1. **Topic DDL is NOT Flyway-managed.** Only `pgmq_*` metadata tables use Flyway. Topic tables (`topic_{name}`, `topic_{name}_p{n}`) are created dynamically by `TopicAdmin` using `IF NOT EXISTS`, serialized by blocking advisory locks.

2. **Topic creation uses `pg_advisory_lock` (blocking), not `pg_try_advisory_lock`.** Concurrent callers wait rather than fail.

3. **Consumers hold pinned connections** for the lifetime of their partition advisory locks. These are acquired directly from the raw `DataSource`, NOT from HikariCP. Returning them to the pool would release the session-scoped lock.

4. **`nextval` is called outside the transaction** (intentionally). Offset gaps from rollbacks are expected and correct.

5. **Inflight watermark pattern:**
   - Producer INSERTs into `pgmq_inflight_offsets` with auto-commit (immediately visible) BEFORE the main transaction.
   - The DELETE happens INSIDE the main transaction (disappears atomically on commit).
   - On rollback: stale marker remains until GC (eligible after 30s).
   - Consumers never read past `MIN(inflight offset) - 1`.

6. **Topics and consumer groups must be explicitly created** before use. No auto-creation.

7. **Initial offset for 'latest' groups** accounts for PostgreSQL sequence `is_called` state. For unused sequences: `committed_offset = last_value - 1`.

8. **Retention jobs are started by the consumer** assigned to a partition, elected via advisory lock (class=4).

9. **Inline compaction:** For compacted topics, DELETE of superseded records happens inside the producer's transaction. The retention job only handles tombstone expiry.

10. **Advisory lock key space** uses two-argument form `pg_advisory_lock(class, id)` with class constants 1–4.

11. **OTel trace context** is stored in the `headers` JSONB column with `_otel_` prefix keys. Consumer spans link to producer spans.

12. **Rebalance delay:** On join, consumer waits `rebalance_delay_ms` (default 500ms) before triggering rebalance to batch concurrent joiners.

13. **Rebalance epoch-polling:** Non-coordinator members detect assignment changes by comparing local `rebalance_epoch` with DB value during heartbeat cycles.

14. **Stale member deletion never self-evicts.** The DELETE always excludes the current member's `member_id`.

15. **Offset commits are monotonically non-decreasing.** Committing offset <= current is a silent no-op.

16. **BatchAccumulator.close() is graceful.** Stops accepting new records, flushes remaining buffered records, waits for completion.

## Naming conventions

- Topic names: `[a-z0-9_]+` (enforced by `Naming.validateTopicName`)
- Tables: `topic_{name}`, `topic_{name}_p{n}`
- Sequences: `topic_{name}_p{n}_offset_seq`
- BRIN indexes: `topic_{name}_p{n}_offset_brin`
- Key indexes (compacted): `topic_{name}_p{n}_key_idx`
- All DDL is idempotent (`IF NOT EXISTS` / `ON CONFLICT DO NOTHING`)

## Metadata tables (Flyway-managed)

| Table | Purpose |
|-------|---------|
| `pgmq_topics` | Topic registry (name, partition count, compacted flag, retention) |
| `pgmq_consumer_groups` | Group registry (group_id, topic, initial offset, rebalance delay, epoch) |
| `pgmq_group_members` | Active member tracking (status, heartbeat_at) |
| `pgmq_partition_assignments` | Current partition→member mapping per group |
| `pgmq_offsets` | Committed offsets per (group, topic, partition) |
| `pgmq_inflight_offsets` | In-progress producer writes (watermark blocking) |

## Dependencies (from build.gradle.kts)

| Library | Version | Purpose |
|---------|---------|---------|
| HikariCP | 5.1.0 | Connection pooling |
| Flyway | 10.21.0 | Metadata schema migrations |
| JDBI 3 | 3.45.4 | SQL convenience (limited use) |
| Guava | 33.3.1-jre | Murmur3 hashing |
| SLF4J | 2.0.16 | Logging API |
| OpenTelemetry | 1.38.0 | Tracing + metrics |
| Kotlin Coroutines | 1.9.0 | Async execution |
| PostgreSQL JDBC | 42.7.4 | Database driver |

Test dependencies: JUnit 5 (5.11.3), MockK (1.13.13), Logback (1.5.12), OTel SDK Testing.

## Design documents

Historical design context lives in `docs/` and `specs/`. These informed the implementation but the source code is authoritative where they differ.

- `docs/PRD.md` — Requirements and scope definition
- `docs/HLD.md` — High-level architecture and schema design
- `docs/LLD.md` — Low-level implementation details
- `specs/001-004` — Phase-by-phase implementation specifications
