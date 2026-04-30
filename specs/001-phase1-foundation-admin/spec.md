# Feature Specification: Phase 1 — Foundation & Admin Bootstrap Layer

**Feature Branch**: `001-phase1-foundation-admin`  
**Created**: 2026-05-01  
**Status**: Draft  
**Input**: User description: "Build Phase 1 of jpgmq: the project foundation and admin/bootstrap layer for a Kotlin/JVM library that embeds Kafka-like messaging semantics on PostgreSQL 17."

## User Scenarios & Testing *(mandatory)*

### User Story 1 - Library Bootstrap and Migration (Priority: P1)

An application developer adds jpgmq as a dependency and creates a client instance. On first startup, the library automatically applies metadata schema migrations to the connected PostgreSQL database so that all internal coordination tables exist. On subsequent startups (same or different application instances), migrations are a no-op.

**Why this priority**: Without the client bootstrap and migration infrastructure, no other library functionality can operate. This is the bedrock of the system.

**Independent Test**: Can be tested by creating a `JpgmqClient` via the builder with a real database connection, verifying all `pgmq_*` metadata tables exist after `build()` returns, and confirming a second `build()` call is idempotent.

**Acceptance Scenarios**:

1. **Given** a PostgreSQL 17 database with no jpgmq tables, **When** a developer calls `JpgmqClient.Builder().dataSource(ds).build()`, **Then** all `pgmq_*` metadata tables are created and the returned client is usable.
2. **Given** a database with existing jpgmq metadata tables at the current schema version, **When** a new client instance is built, **Then** migrations are skipped (no-op) and the client is usable.
3. **Given** two application instances starting concurrently against the same database, **When** both call `build()` simultaneously, **Then** only one applies migrations (Flyway schema lock) while the other waits, and both return usable clients without errors.
4. **Given** a builder with no DataSource configured, **When** `build()` is called, **Then** it fails immediately with a clear error message.

---

### User Story 2 - Topic Creation (Priority: P1)

An application developer creates a named topic with a specified partition count. The library creates all necessary database objects (parent table, partition tables, sequences, indexes) and registers the topic in the metadata registry. The operation is idempotent and safe under concurrent execution from multiple instances.

**Why this priority**: Topics are the fundamental storage unit. Without topic creation, no messages can be produced or consumed. Co-equal priority with bootstrap since it depends directly on it.

**Independent Test**: Can be tested by calling `createTopic()` and verifying that all expected database objects (tables, sequences, indexes) and metadata rows exist.

**Acceptance Scenarios**:

1. **Given** a bootstrapped client and a valid topic name, **When** `createTopic(TopicConfig("orders", partitionCount=4))` is called, **Then** the parent partitioned table, 4 partition tables, 4 offset sequences, 4 BRIN indexes, and a `pgmq_topics` row all exist.
2. **Given** a topic "orders" already exists with 4 partitions, **When** `createTopic(TopicConfig("orders", partitionCount=8))` is called again, **Then** no changes are made (first call wins — existing configuration preserved), and no error is raised.
3. **Given** two instances calling `createTopic("orders")` concurrently, **When** both execute simultaneously, **Then** one acquires the blocking advisory lock and creates the topic; the other waits for the lock, then finds all objects already exist (IF NOT EXISTS / ON CONFLICT DO NOTHING), and returns successfully.
4. **Given** a valid topic name and `compacted=true`, **When** `createTopic()` is called, **Then** an additional key index is created on each partition table.
5. **Given** an invalid topic name (e.g. "Orders-1" — uppercase or hyphens), **When** `createTopic()` is called, **Then** the call fails with a validation error before any DDL is attempted.
6. **Given** a partition count outside the valid range (0 or 257), **When** `createTopic()` is called, **Then** the call fails with a validation error.

---

### User Story 3 - Consumer Group Creation (Priority: P2)

An application developer creates a consumer group for an existing topic, specifying whether consumers should start reading from the earliest record or only records produced after group creation. The library initializes offset tracking rows for all partitions.

**Why this priority**: Consumer groups depend on topics existing. While not needed until consumers are implemented, the offset initialization logic (especially the "latest" semantics) must be correct from the start because it determines what consumers will see.

**Independent Test**: Can be tested by creating a topic, calling `createConsumerGroup()`, and verifying that `pgmq_consumer_groups` and `pgmq_offsets` rows exist with correct initial values.

**Acceptance Scenarios**:

1. **Given** an existing topic "orders" with 4 partitions (no records produced), **When** `createConsumerGroup(ConsumerGroupConfig("my-group", "orders", initialOffset=LATEST))` is called, **Then** a group row exists and 4 offset rows are created with `committed_offset = 0` (sequence `last_value` (1) minus 1, because `is_called=false` for unused sequences).
2. **Given** an existing topic "orders" where partition 0 has had records produced (sequence `last_value=5`, `is_called=true`), **When** a consumer group is created with `initialOffset=LATEST`, **Then** the offset row for partition 0 has `committed_offset = 5`.
3. **Given** an existing topic "orders", **When** `createConsumerGroup(ConsumerGroupConfig("my-group", "orders", initialOffset=EARLIEST))` is called, **Then** all offset rows have `committed_offset = -1`.
4. **Given** a consumer group "my-group" already exists, **When** `createConsumerGroup()` is called again with the same group ID, **Then** no changes are made (ON CONFLICT DO NOTHING) and no error is raised.
5. **Given** a topic "orders" does not exist, **When** `createConsumerGroup(ConsumerGroupConfig("my-group", "orders"))` is called, **Then** the call fails with a clear error indicating the topic must be created first.

---

### User Story 4 - Internal Utilities (Priority: P1)

The library provides internal utilities for topic name validation, database object naming conventions, partition selection (Murmur3 hashing), and advisory lock key management. These are foundational building blocks used by all higher-level components.

**Why this priority**: These utilities are prerequisites for topic creation and all subsequent operations. They have no external dependencies and can be developed and tested in isolation.

**Independent Test**: Each utility can be tested independently as a pure unit test — no database or infrastructure required.

**Acceptance Scenarios**:

1. **Given** a valid topic name "order_events", **When** `Naming.validateTopicName()` is called, **Then** validation passes.
2. **Given** an invalid topic name "Order-Events", **When** `Naming.validateTopicName()` is called, **Then** an `IllegalArgumentException` is thrown.
3. **Given** a topic name and partition number, **When** naming functions are called, **Then** correct table names (`topic_orders_p0`), sequence names (`topic_orders_p0_offset_seq`), and index names are generated.
4. **Given** a non-null key, **When** `PartitionSelector.select(key)` is called, **Then** the same key always maps to the same partition (deterministic).
5. **Given** a null key, **When** `PartitionSelector.select(null)` is called multiple times, **Then** results are distributed across all partitions (non-deterministic, random).
6. **Given** a key that produces a negative hash modulo, **When** `PartitionSelector.select(key)` is called, **Then** the result is a non-negative partition number within the valid range.
7. **Given** advisory lock helper functions, **When** called with appropriate parameters, **Then** they produce deterministic lock keys that avoid collisions between different lock classes.

---

### User Story 5 - Connection Management (Priority: P1)

The library manages two categories of database connections: pooled connections (via HikariCP) for transient operations, and pinned connections (bypassing the pool) for long-lived advisory lock sessions. The developer does not interact with connections directly — they are managed internally.

**Why this priority**: Connection management is required by all database-interacting components. The pooled/pinned distinction is critical for correctness of advisory lock semantics.

**Independent Test**: Can be tested by verifying pooled connections are returned after use, pinned connections remain open until explicitly closed, and the close lifecycle shuts down all connections cleanly.

**Acceptance Scenarios**:

1. **Given** a ConnectionManager instance, **When** `withPooledConnection { }` is called, **Then** a connection from the HikariCP pool is provided for the duration of the block and automatically returned to the pool on completion.
2. **Given** a ConnectionManager instance, **When** `acquirePinnedConnection()` is called, **Then** a connection is acquired directly from the underlying DataSource (not the HikariCP pool) with `autoCommit=true`.
3. **Given** a pinned connection, **When** the caller holds it for an extended period, **Then** the connection is NOT returned to the pool and does NOT count against the pool maximum.
4. **Given** a ConnectionManager instance with active pinned connections, **When** `close()` is called, **Then** all tracked pinned connections are force-closed immediately (releasing advisory locks), the HikariCP pool is shut down, and no grace period is applied.
5. **Given** a closed ConnectionManager, **When** any connection method is called, **Then** an `IllegalStateException` is thrown.

---

### Edge Cases

- What happens when the PostgreSQL database is unreachable during `build()`? The builder fails with a connection error propagated from HikariCP/Flyway.
- What happens when a topic name is empty? Validation rejects it (does not match `[a-z0-9_]+`).
- What happens when `createConsumerGroup()` is called with a group ID that references a different topic than an existing group with the same ID? The `ON CONFLICT DO NOTHING` on the primary key means the existing group (and its topic association) is preserved — no error, no change.
- What happens when concurrent instances run Flyway migrations with different schema versions? Flyway's built-in schema lock serializes migration application — only one applies at a time, and it runs all pending migrations in order.
- What happens when the advisory lock key derivation produces hash collisions for different topic names? Collisions cause serialization (one waits for the other) but not incorrect behavior, because all DDL is idempotent (`IF NOT EXISTS`).

## Requirements *(mandatory)*

### Functional Requirements

- **FR-001**: System MUST provide a `JpgmqClient.Builder` that accepts a `javax.sql.DataSource` and produces a configured client instance.
- **FR-002**: System MUST apply Flyway migrations on `build()`, creating all `pgmq_*` metadata tables idempotently, guarded by Flyway's schema lock.
- **FR-003**: System MUST provide a `createTopic()` operation that creates the parent partitioned table, all partition tables, offset sequences, BRIN indexes, and (for compacted topics) key indexes. Returns a sealed result: `Created` (topic was new) or `AlreadyExists(existingConfig)` (topic previously existed with its original configuration).
- **FR-004**: System MUST protect topic DDL with a per-topic blocking advisory lock (`pg_advisory_lock`, class=1) so concurrent callers wait rather than fail.
- **FR-005**: System MUST use `IF NOT EXISTS` for all topic DDL and `ON CONFLICT DO NOTHING` for metadata inserts, ensuring full idempotency.
- **FR-006**: System MUST validate topic names against the pattern `[a-z0-9_]+` and partition counts against the range 1..256 before any DDL execution.
- **FR-007**: System MUST provide a `createConsumerGroup()` operation that inserts a group registry row and initializes offset rows for all partitions of the referenced topic. Returns a sealed result: `Created` or `AlreadyExists(existingConfig)`.
- **FR-008**: System MUST enforce that the referenced topic exists before creating a consumer group (fail with a clear error if not).
- **FR-009**: System MUST initialize offsets for `LATEST` groups by reading each partition sequence's `last_value` and `is_called` state — using `last_value` if `is_called=true`, or `last_value - 1` if `is_called=false`.
- **FR-010**: System MUST initialize offsets for `EARLIEST` groups to -1 for all partitions.
- **FR-011**: System MUST provide `Naming` utilities for generating table, sequence, and index names from topic name and partition number.
- **FR-012**: System MUST provide `PartitionSelector` using Guava Murmur3 for deterministic key-based partition selection, with `ThreadLocalRandom` for null-key records.
- **FR-013**: System MUST provide `AdvisoryLocks` helpers that generate deterministic lock keys using class constants (1-4) and two-argument advisory lock functions.
- **FR-014**: System MUST provide `ConnectionManager` with explicit separation between pooled connections (HikariCP) and pinned connections (direct DataSource acquisition).
- **FR-015**: System MUST ensure pinned connections are never returned to the HikariCP pool.
- **FR-016**: System MUST implement `ConnectionManager.close()` that shuts down the pool and all tracked pinned connections.
- **FR-017**: System MUST preserve existing topic configuration on repeated `createTopic()` calls (first call wins).
- **FR-018**: Consumer group creation MUST be idempotent — repeated calls with the same group ID are silent no-ops.

### Key Entities

- **Topic**: A named, partitioned log. Attributes: name, partition count, compacted flag, optional retention period. Represented in both DDL (tables/sequences) and metadata (`pgmq_topics` row).
- **Consumer Group**: A coordination unit for offset tracking. Attributes: group ID, associated topic, initial offset policy, rebalance delay. Represented in `pgmq_consumer_groups` with per-partition offset tracking in `pgmq_offsets`.
- **Connection (Pooled)**: Short-lived database connection drawn from HikariCP for transient operations. Returned after each use.
- **Connection (Pinned)**: Long-lived database connection held outside the pool for advisory lock sessions. Persists until explicit release.
- **Advisory Lock**: PostgreSQL session-scoped lock used for coordination. Four classes: Topic DDL (1), Partition Consumer (2), Rebalance (3), Retention (4).

## Success Criteria *(mandatory)*

### Measurable Outcomes

- **SC-001**: A fresh client instance can be created and bootstrapped (migrations applied) within 5 seconds against a local PostgreSQL instance.
- **SC-002**: Topic creation for a 4-partition non-compacted topic completes within 2 seconds on a local PostgreSQL instance.
- **SC-003**: 10 concurrent client instances bootstrapping against the same database all succeed without errors (Flyway schema lock serialization).
- **SC-004**: 10 concurrent `createTopic()` calls for the same topic from different threads all succeed without errors (advisory lock serialization).
- **SC-005**: Consumer group creation correctly initializes offsets — verified by querying `pgmq_offsets` and confirming values match the expected initial offset semantics (latest/earliest).
- **SC-006**: All internal utilities (Naming, PartitionSelector, AdvisoryLocks) pass comprehensive unit tests covering determinism, edge cases, and boundary conditions without any database dependency.
- **SC-007**: The library's metadata migration is limited exclusively to `pgmq_*` tables — no topic DDL appears in Flyway migrations.
- **SC-008**: Integration tests pass reliably against a Docker Compose PostgreSQL 17 Alpine instance (port 5433).

## Clarifications

### Session 2026-05-01

- Q: How should ConnectionManager handle pre-pooled DataSources (e.g., user passes HikariDataSource) given that pinned connections must bypass the pool? → A: Require raw/unpooled DataSource; reject if HikariDataSource detected at build time.
- Q: What should ConnectionManager.close() do with outstanding pinned connections? → A: Force-close all tracked pinned connections immediately (no grace period). Advisory locks release atomically on connection close.
- Q: When createTopic/createConsumerGroup is called with config that differs from an existing topic/group, what does the caller observe? → A: Return a sealed result (`Created` or `AlreadyExists(existingConfig)`) — no exception. Caller can inspect if needed.
- Q: Should Phase 1 create placeholder directories/files for later-phase packages (producer, consumer, rebalance, etc.)? → A: No. Phase 1 creates only files with real implementation (connection/, admin/, internal/, JpgmqClient.kt, migration SQL). Future phases create their own files.
- Q: What is the integration test cleanup strategy for topic objects created during tests? → A: UUID-suffixed topic names, no per-test cleanup. Rely on ephemeral Docker DB (fresh on each `test-up.sh`).

## Assumptions

- PostgreSQL 17 Alpine is the only supported and tested database engine.
- The developer MUST provide a raw/unpooled `javax.sql.DataSource` (e.g., `PGSimpleDataSource`). The builder rejects pre-pooled DataSources (e.g., `HikariDataSource`) with a clear error at build time. The library creates its own internal HikariCP pool wrapping this raw DataSource for pooled operations, and acquires pinned connections directly from the same raw DataSource.
- Topic names and group IDs are chosen by the application developer and are not generated by the library.
- The Docker Compose test environment exposes PostgreSQL on port 5433 with database `jpgmq_test`, user `jpgmq`, password `jpgmq`.
- Gradle is the build system using Kotlin DSL (`build.gradle.kts`).
- The library uses Kotlin coroutines but Phase 1 does not exercise coroutine-based operations (those come with Producer/Consumer in later phases).
- OpenTelemetry is accepted as a dependency in Phase 1 (for the builder plumbing) but no spans or metrics are emitted in this phase.
- Flyway is configured with `baselineOnMigrate = true` and migrations live in `src/main/resources/db/migration/`.
- Integration tests are tagged `@Tag("integration")` and run via a separate Gradle `integrationTest` task.
- Integration tests use UUID-suffixed topic names (e.g., `orders_${UUID}`) to avoid state bleed. No per-test cleanup is performed; the Docker Compose DB is ephemeral and recreated by `test-up.sh`.
- Unit tests (Naming, PartitionSelector, AdvisoryLocks) require no infrastructure and run via the default `./gradlew test` task.
