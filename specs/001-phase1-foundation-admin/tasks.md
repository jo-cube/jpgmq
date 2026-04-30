# Tasks: Phase 1 — Foundation & Admin Bootstrap Layer

**Input**: Design documents from `/specs/001-phase1-foundation-admin/`
**Prerequisites**: plan.md, spec.md, research.md, data-model.md, contracts/

**Tests**: Included alongside implementation tasks (explicitly requested).

**Organization**: Tasks are grouped by component area per user request: project scaffolding, migration, internal utilities, connection management, TopicAdmin, JpgmqClient bootstrap, and tests.

## Format: `[ID] [P?] [Story?] Description`

- **[P]**: Can run in parallel (different files, no dependencies)
- **[Story]**: Which user story this task belongs to (US1–US5)

## User Story Mapping

| Label | Story | Priority |
|-------|-------|----------|
| US1 | Library Bootstrap and Migration | P1 |
| US2 | Topic Creation | P1 |
| US3 | Consumer Group Creation | P2 |
| US4 | Internal Utilities | P1 |
| US5 | Connection Management | P1 |

---

## Phase 1: Project Scaffolding

**Purpose**: Initialize Gradle project, dependencies, Docker Compose, and test infrastructure

- [x] T001 Create `settings.gradle.kts` with project name "jpgmq" and plugin management (Kotlin 2.0.x)
- [x] T002 Create `build.gradle.kts` with Kotlin JVM plugin (JVM 17 target), all dependencies (HikariCP 5.1.x, Flyway 10.x, JDBI 3.45.x, Guava 33.x, SLF4J 2.0.x, OpenTelemetry SDK 1.38.x, Kotlin Coroutines 1.9.x, PostgreSQL JDBC 42.7.x), test dependencies (JUnit 5.11.x, MockK 1.13.x, Logback for test runtime), and `integrationTest` source set configuration per research.md
- [x] T003 [P] Create `docker/docker-compose.yml` with PostgreSQL 17 Alpine service on port 5433, database `jpgmq_test`, user `jpgmq`, password `jpgmq`, and `pg_isready` health check
- [x] T004 [P] Create `scripts/test-up.sh` that starts Docker Compose and waits for Postgres health check
- [x] T005 [P] Create `scripts/test-down.sh` that stops and removes Docker Compose containers
- [x] T006 [P] Create `.gitignore` for Gradle builds, IDE files, and Docker volumes
- [x] T007 Create `gradle/wrapper/gradle-wrapper.properties` (Gradle 8.x) and generate wrapper scripts

**Checkpoint**: Project builds with `./gradlew build` (no source yet, just compiles empty project)

---

## Phase 2: Flyway Migration

**Purpose**: Define the metadata schema SQL that Flyway will manage

- [x] T008 [US1] Create `src/main/resources/db/migration/V1__create_metadata_tables.sql` with all 6 metadata tables: `pgmq_topics`, `pgmq_consumer_groups`, `pgmq_group_members`, `pgmq_partition_assignments`, `pgmq_offsets`, `pgmq_inflight_offsets` — including all columns, constraints, foreign keys, indexes, and CHECK constraints per data-model.md

**Checkpoint**: Migration SQL is syntactically valid and creates all `pgmq_*` tables when applied

---

## Phase 3: Internal Utilities (US4)

**Purpose**: Pure utility classes with no external dependencies — testable without a database

> **Note (Constitution XVI)**: Tests are developed first/alongside implementation. All tasks below are [P] (parallel) — write tests and implementation concurrently within each utility.

### Naming

- [x] T012 [P] [US4] Write unit tests in `src/test/kotlin/io/jpgmq/internal/NamingTest.kt` — validate valid names pass, invalid names throw, all naming functions produce correct output per contracts/internal-utilities.md examples
- [x] T009 [P] [US4] Implement `Naming` object in `src/main/kotlin/io/jpgmq/internal/Naming.kt` — `validateTopicName()` (regex `[a-z0-9_]+`), `topicTable()`, `partitionTable()`, `offsetSequence()`, `brinIndex()`, `keyIndex()` per contracts/internal-utilities.md

### PartitionSelector

- [x] T013 [P] [US4] Write unit tests in `src/test/kotlin/io/jpgmq/internal/PartitionSelectorTest.kt` — determinism (same key/count = same partition), null key distribution, negative modulo handling, partitionCount=1 always returns 0, partitionCount=0 throws
- [x] T010 [P] [US4] Implement `PartitionSelector` class in `src/main/kotlin/io/jpgmq/internal/PartitionSelector.kt` — Guava `Hashing.murmur3_32_fixed()` for non-null keys, `ThreadLocalRandom` for null keys, negative modulo correction per contracts/internal-utilities.md

### AdvisoryLocks

- [x] T014 [P] [US4] Write unit tests in `src/test/kotlin/io/jpgmq/internal/AdvisoryLocksTest.kt` — key generation determinism, different topics produce different keys, class constants are distinct, extension functions construct correct SQL
- [x] T011 [P] [US4] Implement `AdvisoryLockClass` constants and `AdvisoryLocks` object in `src/main/kotlin/io/jpgmq/internal/AdvisoryLocks.kt` — key generation functions (`topicDdlKey`, `partitionKey`, `rebalanceKey`, `retentionKey`) and `Connection` extension functions (`advisoryLock`, `tryAdvisoryLock`, `releaseAdvisoryLock`) per contracts/internal-utilities.md

**Checkpoint**: `./gradlew test` passes — all internal utilities verified without Docker

---

## Phase 4: Connection Management (US5)

**Purpose**: HikariCP pooled connections + pinned (direct DataSource) connections with lifecycle management

> **Note (Constitution XVI)**: Tests are developed alongside implementation. Unit tests (T016) are [P] with implementation (T015).

### Implementation + Tests

- [x] T015 [US5] Implement `ConnectionManager` class in `src/main/kotlin/io/jpgmq/connection/ConnectionManager.kt` — constructor accepts raw DataSource + config params, creates internal HikariDataSource wrapping it; `withPooledConnection {}` borrows/returns from pool; `acquirePinnedConnection()` acquires directly from raw DataSource with `autoCommit=true` and tracks in thread-safe collection; `applyMigrations()` runs Flyway against the DataSource; `close()` force-closes pinned connections then shuts down pool; all methods check closed state per contracts/connection-manager.md
- [x] T016 [P] [US5] Write unit tests in `src/test/kotlin/io/jpgmq/connection/ConnectionManagerTest.kt` — verify closed state throws IllegalStateException on all methods, verify withPooledConnection returns connection to pool (mock DataSource), verify acquirePinnedConnection sets autoCommit=true
- [x] T017 [US5] Write integration test in `src/integrationTest/kotlin/io/jpgmq/connection/ConnectionManagerIntegrationTest.kt` — verify pooled connection executes query and is returned, verify pinned connection stays open across multiple operations, verify `close()` invalidates all pinned connections, verify migration applies successfully against real Postgres (tagged `@Tag("integration")`)

**Checkpoint**: ConnectionManager lifecycle works end-to-end against Docker Postgres. Unit + integration tests pass before proceeding to Phase 5.

---

## Phase 5: Topic Creation (US2)

**Purpose**: `TopicAdmin.createTopic()` — idempotent DDL with advisory lock serialization

> **Note (Constitution XVI)**: Tests are developed alongside implementation. Integration test T022 is [P] with T021 — write test expectations first, then make them pass.

### Implementation + Tests

- [x] T020 [P] [US2] Create data classes in `src/main/kotlin/io/jpgmq/admin/TopicConfig.kt` — `TopicConfig` data class and `TopicCreateResult` sealed class per contracts/topic-admin.md
- [x] T021 [US2] Implement `TopicAdmin.createTopic()` in `src/main/kotlin/io/jpgmq/admin/TopicAdmin.kt` — validate name and partition count, acquire advisory lock (class=1, topicDdlKey), execute DDL (parent table PARTITION BY LIST, partition tables, sequences, BRIN indexes, key indexes if compacted), INSERT metadata ON CONFLICT DO NOTHING, check if row was inserted or already existed to determine result, release lock per contracts/topic-admin.md and research.md §5
- [x] T022 [P] [US2] Write integration test in `src/integrationTest/kotlin/io/jpgmq/admin/TopicAdminIntegrationTest.kt` — verify createTopic creates parent table + partition tables + sequences + BRIN indexes + metadata row; verify compacted topic creates key indexes; verify second call returns AlreadyExists with original config; verify invalid name throws IllegalArgumentException; verify partition count 0 and 257 throw; verify concurrent createTopic from multiple threads all succeed; include `assertTimeout(Duration.ofSeconds(2))` for single 4-partition topic creation per SC-002 (tagged `@Tag("integration")`)

**Checkpoint**: Topic creation verified — all database objects exist, idempotent, concurrent-safe. Integration tests pass before proceeding to Phase 6.

---

## Phase 6: JpgmqClient Bootstrap (US1)

**Purpose**: Library entry point with builder pattern, validation, migration invocation, and resource lifecycle. Depends on Phase 4 (ConnectionManager) and Phase 5 (TopicAdmin).

> **Note (Constitution XVI)**: Tests are developed alongside implementation. Integration test T019 is [P] with T018.

### Implementation + Tests

- [x] T018 [US1] Implement `JpgmqClient` class and `Builder` in `src/main/kotlin/io/jpgmq/JpgmqClient.kt` — Builder stores DataSource + pool config; `build()` validates DataSource is non-null and not `HikariDataSource`, creates `ConnectionManager`, calls `applyMigrations()`, creates `TopicAdmin`, returns configured `JpgmqClient`; `JpgmqClient` exposes `val admin: TopicAdmin` and `close()` delegates to ConnectionManager per contracts/jpgmq-client.md
- [x] T019 [P] [US1] Write integration test in `src/integrationTest/kotlin/io/jpgmq/JpgmqClientIntegrationTest.kt` — verify `build()` applies migrations and all `pgmq_*` tables exist; verify second `build()` is idempotent (no error); verify builder without DataSource throws IllegalStateException; verify passing HikariDataSource throws IllegalArgumentException; verify `close()` releases resources; include `assertTimeout(Duration.ofSeconds(5))` for bootstrap per SC-001 (tagged `@Tag("integration")`)

**Checkpoint**: `JpgmqClient.Builder().dataSource(ds).build()` works end-to-end, migrations applied. Integration tests pass before proceeding to Phase 7.

---

## Phase 7: Consumer Group Creation (US3)

**Purpose**: `TopicAdmin.createConsumerGroup()` — offset initialization with sequence `is_called` awareness

> **Note (Constitution XVI)**: Tests are developed alongside implementation. Integration test T025 is [P] with T024.

### Implementation + Tests

- [x] T023 [P] [US3] Create data classes in `src/main/kotlin/io/jpgmq/admin/ConsumerGroupConfig.kt` — `ConsumerGroupConfig` data class, `InitialOffset` enum, and `ConsumerGroupCreateResult` sealed class per contracts/topic-admin.md
- [x] T024 [US3] Implement `TopicAdmin.createConsumerGroup()` in `src/main/kotlin/io/jpgmq/admin/TopicAdmin.kt` — verify topic exists (throw IllegalStateException if not), INSERT group row ON CONFLICT DO NOTHING, for EARLIEST set all offsets to -1, for LATEST read each partition sequence's `last_value` and `is_called` (use `last_value` if `is_called=true`, else `last_value - 1`), INSERT offset rows, determine Created vs AlreadyExists per contracts/topic-admin.md and research.md §6
- [x] T025 [P] [US3] Write integration test in `src/integrationTest/kotlin/io/jpgmq/admin/TopicAdminConsumerGroupIntegrationTest.kt` — verify EARLIEST sets committed_offset=-1 for all partitions; verify LATEST on unused sequence sets committed_offset=0; verify LATEST on used sequence sets committed_offset=last_value; verify missing topic throws IllegalStateException; verify duplicate group returns AlreadyExists (tagged `@Tag("integration")`)

**Checkpoint**: Consumer group creation verified — offsets correctly initialized for both policies. Integration tests pass before proceeding to Phase 8.

---

## Phase 8: Polish & Cross-Cutting Concerns

**Purpose**: Concurrency validation, full lifecycle test, and build verification

- [x] T026 Write concurrency integration test in `src/integrationTest/kotlin/io/jpgmq/ConcurrencyIntegrationTest.kt` — verify 10 concurrent `JpgmqClient.Builder().build()` calls against same database all succeed; verify 10 concurrent `createTopic()` calls for same topic all succeed without error (tagged `@Tag("integration")`)
- [x] T027 Run `./gradlew test` to verify all unit tests pass
- [x] T028 Run `./scripts/test-up.sh && ./gradlew integrationTest` to verify all integration tests pass
- [x] T029 Validate quickstart.md scenarios manually — create client, create topic, create consumer group, shutdown

---

## Dependencies & Execution Order

### Phase Dependencies

- **Phase 1 (Scaffolding)**: No dependencies — start immediately
- **Phase 2 (Migration)**: Depends on Phase 1 (needs project structure for resource files)
- **Phase 3 (Internal Utilities)**: Depends on Phase 1 only (no DB needed)
- **Phase 4 (Connection Management)**: Depends on Phase 1 + Phase 2 (migration SQL must exist for `applyMigrations()`)
- **Phase 5 (Topic Creation)**: Depends on Phase 3 (Naming, AdvisoryLocks) + Phase 4 (ConnectionManager)
- **Phase 6 (JpgmqClient)**: Depends on Phase 4 (ConnectionManager) + Phase 5 (TopicAdmin must exist to compile)
- **Phase 7 (Consumer Group)**: Depends on Phase 5 (topic must exist)
- **Phase 8 (Polish)**: Depends on all above

### Recommended Execution Order

> **Constitution XVI compliance**: Each phase's tests pass at the checkpoint before the next phase begins. Tests marked [P] are developed alongside their implementation within the same phase.

```
T001 → T002 → T007                          (sequential: project must build)
T003, T004, T005, T006                       (parallel: independent infra files)
T008                                          (migration SQL)
T009, T010, T011, T012, T013, T014           (parallel: utilities + tests concurrently)
── Checkpoint: ./gradlew test passes (Phase 3 complete) ──
T015, T016                                   (parallel: ConnectionManager impl + unit tests)
T017                                          (ConnectionManager integration test)
── Checkpoint: Phase 4 unit + integration tests pass ──
T020, T023                                   (parallel: data classes for admin package)
T021, T022                                   (parallel: createTopic impl + integration test)
── Checkpoint: Phase 5 integration tests pass ──
T018, T019                                   (parallel: JpgmqClient impl + integration test)
── Checkpoint: Phase 6 integration tests pass ──
T024, T025                                   (parallel: createConsumerGroup impl + integration test)
── Checkpoint: Phase 7 integration tests pass ──
T026                                          (concurrency test — cross-phase validation)
T027, T028, T029                             (final verification)
```

### Parallel Opportunities

```bash
# After Phase 1 scaffolding completes, launch in parallel:
Task T003: "Docker Compose config"
Task T004: "test-up.sh"
Task T005: "test-down.sh"
Task T006: ".gitignore"

# Internal utilities + tests — all independent files (Phase 3):
Task T009: "Naming.kt"          + Task T012: "NamingTest.kt"
Task T010: "PartitionSelector.kt" + Task T013: "PartitionSelectorTest.kt"
Task T011: "AdvisoryLocks.kt"   + Task T014: "AdvisoryLocksTest.kt"

# Connection Management (Phase 4):
Task T015: "ConnectionManager.kt" + Task T016: "ConnectionManagerTest.kt"

# Data classes — independent of each other:
Task T020: "TopicConfig.kt + TopicCreateResult"
Task T023: "ConsumerGroupConfig.kt + ConsumerGroupCreateResult"

# Within-phase parallel (implementation + test):
Task T021: "createTopic()"      + Task T022: "TopicAdminIntegrationTest.kt"
Task T018: "JpgmqClient.kt"    + Task T019: "JpgmqClientIntegrationTest.kt"
Task T024: "createConsumerGroup()" + Task T025: "TopicAdminConsumerGroupIntegrationTest.kt"
```

---

## Implementation Strategy

### Sequential Build-Up

1. **Scaffold** (T001–T007): Get `./gradlew build` working with empty source sets
2. **Migration + Utilities** (T008–T014): Foundation layer — verify with `./gradlew test`
3. **Connection** (T015–T017): Connection lifecycle — verify with unit + integration tests
4. **Topic Admin** (T020–T022): Data classes + createTopic — verify with integration tests
5. **Client Bootstrap** (T018–T019): JpgmqClient wiring — verify with integration tests
6. **Consumer Groups** (T023–T025): createConsumerGroup — verify with integration tests
7. **Validate** (T026–T029): Full concurrency + lifecycle confirmation

### MVP Definition

After T022 completes (topic creation integration tests pass), the library delivers:
- Client bootstrap with migrations
- Topic creation with full idempotency and concurrency safety
- All internal utilities operational

Consumer group creation (T023–T025) adds P2 functionality on top.
