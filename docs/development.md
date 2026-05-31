# Development Guide

## Prerequisites

- JDK 17+
- Docker (for integration tests)
- Gradle (wrapper included — use `./gradlew`)

## Repository Layout

```
src/main/kotlin/io/jpgmq/
├── JpgmqClient.kt                 Entry point (builder pattern)
├── admin/                          TopicAdmin, TopicConfig, ConsumerGroupConfig
├── producer/                       Producer, ProducerImpl, ProducerRecord, RecordAddress, BatchAccumulator
├── consumer/                       Consumer, ConsumerImpl, ConsumerConfig, ConsumerRecord, PartitionFetcher, OffsetStore
├── connection/                     ConnectionManager (HikariCP + raw DataSource)
├── rebalance/                      RebalanceCoordinator, MembershipHeartbeat, MemberStatus, StickyRoundRobin
├── watermark/                      WatermarkTracker
├── retention/                      RetentionJob
├── otel/                           Instrumentation (spans, metrics, OTel context propagation)
└── internal/                       AdvisoryLocks, Naming, PartitionSelector, HeaderCodec

src/main/resources/db/migration/
├── V1__create_metadata_tables.sql  pgmq_* metadata tables
└── V2__add_rebalance_epoch.sql     Adds rebalance_epoch column

src/test/kotlin/io/jpgmq/          Unit tests (no Docker, no DB)
src/integrationTest/kotlin/io/jpgmq/  Integration tests (requires Postgres)

docker/docker-compose.yml           Postgres 17 Alpine on port 5433 (tmpfs)
scripts/test-up.sh                  Start test database
scripts/test-down.sh                Stop test database and remove volumes
```

## Build Commands

```bash
# Compile
./gradlew compileKotlin

# Run unit tests only (no DB required)
./gradlew test

# Start test Postgres
./scripts/test-up.sh

# Run integration tests
./gradlew integrationTest

# Run unit + integration tests
./gradlew verify

# Alias for full local verification
./gradlew ci

# Stop test Postgres
./scripts/test-down.sh

# Full build (compile + unit tests; integration tests remain explicit)
./gradlew build
```

## Docker Compose Workflow

The integration test database is PostgreSQL 17 Alpine on port **5433** (not 5432) using tmpfs for speed.

```bash
# Start
./scripts/test-up.sh
# → Postgres ready on localhost:5433, database: jpgmq_test, user: jpgmq, password: jpgmq

# Run tests
./gradlew integrationTest

# Tear down (removes volumes)
./scripts/test-down.sh
```

Alternatively, manage docker compose directly:
```bash
docker compose -f docker/docker-compose.yml up -d
docker compose -f docker/docker-compose.yml down -v
```

## Running a Focused Test

```bash
# Single unit test class
./gradlew test --tests "io.jpgmq.internal.NamingTest"

# Single integration test class
./gradlew integrationTest --tests "io.jpgmq.e2e.ProducerConsumerE2ETest"

# Single test method
./gradlew test --tests "io.jpgmq.internal.NamingTest.validates topic names"
```

## Code Conventions

- **Package**: `io.jpgmq`
- **Topic names**: `[a-z0-9_]+` (enforced by `Naming.validateTopicName`)
- **All DDL is idempotent**: `IF NOT EXISTS` / `ON CONFLICT DO NOTHING`
- **Advisory locks**: Two-argument form `pg_advisory_lock(class, id)`, classes 1–4
- **Coroutines**: Suspend functions for all I/O operations
- **AutoCloseable**: All resources implement `AutoCloseable` (`JpgmqClient`, `Producer`, `Consumer`)
- **SQL access**: Raw JDBC throughout the library
- **Naming conventions**:
  - Tables: `topic_{name}`, `topic_{name}_p{n}`
  - Sequences: `topic_{name}_p{n}_offset_seq`
  - BRIN indexes: `topic_{name}_p{n}_offset_brin`
  - Key indexes (compacted): `topic_{name}_p{n}_key_idx`

## Adding a Flyway Migration

1. Create a new file in `src/main/resources/db/migration/` following the naming pattern:
   ```
   V{next_number}__{description}.sql
   ```
2. Only metadata tables (`pgmq_*`) go in Flyway migrations. Topic partition tables are created dynamically.
3. Use `IF NOT EXISTS` / `ADD COLUMN IF NOT EXISTS` for idempotency.
4. Run integration tests to verify.

## Adding/Modifying Topic DDL

Topic tables are created dynamically by `TopicAdmin.createTopic()`:

1. Modify the DDL in `TopicAdmin.kt` (look for `CREATE TABLE IF NOT EXISTS` blocks).
2. All DDL must be idempotent — existing topics must not break.
3. Topic creation is serialized by a class-1 blocking advisory lock.
4. Run `TopicAdminIntegrationTest` to verify.

## Debugging Integration Tests

**Tests hang:**
- Check if Postgres is running: `docker compose -f docker/docker-compose.yml ps`
- Check port 5433 is available: `lsof -i :5433`
- Advisory locks can block indefinitely — check for leaked connections from prior test runs. Restart Postgres.

**State bleed between tests:**
- Each integration test should create topics with UUID suffixes (check existing tests for the pattern).
- If tests fail with "already exists" errors, the database may have state from a prior run. Run `./scripts/test-down.sh && ./scripts/test-up.sh`.

**Connection issues:**
- Default test URL: `jdbc:postgresql://localhost:5433/jpgmq_test`
- User/password: `jpgmq` / `jpgmq`

**Viewing test output:**
- Integration tests have `showStandardStreams = true` in the Gradle config. Log output appears in the console.
