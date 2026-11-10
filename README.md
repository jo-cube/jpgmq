# jpgmq

An embedded Kotlin/JVM library for PostgreSQL 18+, requiring Java 25 or newer.
Applications supply a JDBC `DataSource`; PostgreSQL provides storage and coordination.

Milestones 1–2 provide database initialization, immutable topic definitions, and
transactional offset reservation. Records, producers, consumers, retention
maintenance, and compaction are not implemented yet.

## Initialize

```kotlin
import jpgmq.Jpgmq

Jpgmq.initialize(dataSource)
```

Call this blocking operation at application startup, outside application transactions.
The source must return connections to the same database and user. Allow Flyway
to borrow two connections per concurrent initialization; a pool with only one
connection cannot run its PostgreSQL migrations. jpgmq closes its borrowed
connections and never closes the source. Use a user with `CONNECT` and
`CREATE` on the database, or ownership of a pre-created empty `jpgmq` schema.
No superuser privileges are required for initialization.

Initialization rejects servers older than PostgreSQL 18 before making schema changes.
It creates the dedicated `jpgmq` schema and `jpgmq.flyway_schema_history`. The first
SQL migration records the schema's purpose with a schema comment. V2 adds
`jpgmq.topics` and `jpgmq.partition_offsets`; there is no physical record storage.
Migrations are packaged under `jpgmq/db/migration` to keep them separate from an
application's migrations.

Repeated calls validate history and apply pending migrations. Independent application
instances can initialize concurrently: Flyway coordinates migration execution using
PostgreSQL advisory locks and retries races during initial schema creation. This is
not one atomic transaction around the whole startup operation: the schema and history
table can remain after a failed migration, while the failed transactional SQL migration
is rolled back. Correct the cause and retry. Database errors and Flyway validation or
migration errors propagate; unsupported database/version checks throw
`IllegalStateException`. Initialization never baselines or repairs existing history.
Reserve `jpgmq` for this library; a nonempty schema without history is refused.

## Topics and offsets

```kotlin
import jpgmq.Jpgmq
import jpgmq.TopicConfig
import jpgmq.TopicPartition
import java.time.Duration

dataSource.connection.use { connection ->
    connection.autoCommit = false
    try {
        val topic = Jpgmq.createTopic(
            connection,
            TopicConfig("events", partitionCount = 4, retention = Duration.ofDays(7)),
        )
        val ranges = Jpgmq.reserveOffsets(
            connection,
            mapOf(TopicPartition(topic.id, 0) to 100, TopicPartition(topic.id, 1) to 20),
        )
        // Each value in ranges is an inclusive LongRange, provisional until commit.
        connection.commit()
    } catch (failure: Throwable) {
        connection.rollback()
        throw failure
    }
}
```

Names are case-sensitive: 1–249 ASCII letters, digits, `.`, `_`, or `-`, excluding
`.` and `..`. Partition counts are fixed and positive. `compacted` defaults to
`false`; retention is a positive whole-millisecond `java.time.Duration` fitting
in a `Long`, or `null` (the default) for unlimited. These are metadata settings;
no retention or compaction work runs. A matching creation returns the same topic
identity and configuration; a conflicting definition throws `IllegalArgumentException`.
Concurrent creators wait for the winning transaction to commit or roll back.
Topic identities are database-assigned and may have gaps; offset counters use no sequences.

Both operations require `autoCommit=false`. They do not commit, roll back, close,
retain, or change the transaction mode of the supplied connection. Roll back on
SQL failure; retry the entire transaction for serialization/deadlock errors.
PostgreSQL's default `READ COMMITTED` works directly; stronger isolation may require
retries. Reserve all partitions in one call, or maintain global `(topicId, partition)`
order across multiple calls in one transaction to avoid introducing lock-order cycles.

Reservations start at zero. Each count is a positive `Int`; an empty map is a no-op.
One ordered `FOR NO KEY UPDATE` query locks and validates all requested rows before
one JDBC batch updates the counters. Unknown partitions, invalid counts, and `Long`
overflow fail before counter changes. Locks remain until the caller ends the
transaction, so later reservations on the same partition cannot commit before an
earlier successful reservation. Rollback (including savepoint rollback) makes its
uncommitted offsets reusable. Different partitions can progress independently.
The largest allocatable offset is `Long.MAX_VALUE - 1`, leaving a representable
next-offset counter. Requests use two query parameters per partition and remain
subject to JDBC parameter limits.

The partition primary key supports lookups; the counter has no index. A composite
foreign key carries the fixed partition count into each partition row to enforce
its upper bound without triggers. This requires one additional static unique key
on `(topic_id, partition_count)` in topic metadata.

Committed reservations currently advance counters without storing records. They
alone provide no end-to-end message visibility guarantee; transactional record
insertion must complete that guarantee in a later milestone. Reserve offsets and
insert their eventual records in the same transaction when that feature exists.

## Build and validate

Development requires an installed JDK 25 and Docker with Compose. No system Gradle
installation is needed; the wrapper pins Gradle 9.7.1 and verifies its distribution
checksum.

```sh
./gradlew assemble                 # compile and package, no database required
./gradlew test                     # metadata validation unit tests
docker compose up -d --wait --wait-timeout 90
./gradlew clean build              # includes all PostgreSQL integration tests
docker compose down --volumes
```

Run `down --volumes` even if validation fails. The Compose project `jpgmq-test` is
reserved for these disposable tests. Data lives in tmpfs and is discarded when
containers stop. Images are pinned to PostgreSQL 18.6 and 17.11 on Alpine 3.24;
17 exists only to test the minimum-version rejection. Ports are bound to loopback.
Test credentials are local and disposable: `postgres` / `jpgmq-test`.

Tests create a uniquely named database and a nonsuperuser owner per test and drop
both in cleanup. The test harness needs the Compose superuser to create these
fixtures and inject a migration failure; the library itself uses the restricted
owner. The suite verifies fresh, repeated, and concurrent initialization, existing
schemas, actual PostgreSQL 17 rejection, authentication failure, checksum validation,
transactional migration rollback, upgrade, and connection/source ownership. Topic and
offset tests cover matching/conflicting creation, independent partitions, batches,
rollback/savepoints, controlled commit and lock ordering, constraints, counter
exhaustion, and transaction failure/retry.
Concurrency uses barriers and bounded waits, with no timing sleeps. A forced
schema-creation race waits until PostgreSQL reports all eight initializers blocked
on the uncommitted schema, then releases them together. Integration
tests always execute when requested; Gradle does not cache external database state.

```sh
./gradlew integrationTest          # only database tests; Compose must be healthy
```

If ports are occupied, export `JPGMQ_TEST_PORT` and/or `JPGMQ_TEST_OLD_PORT` before
both Compose and Gradle (defaults: 55432 and 55433). Tests fail if either database
is unavailable; they are never silently skipped. Reports are in
`build/reports/tests/integrationTest/index.html`. `.editorconfig` defines formatting;
there is no additional formatter or static-analysis plugin. The Kotlin compiler
treats warnings as errors. Use `git diff --check` for whitespace validation.

## Development notes

The build uses Kotlin 2.4.21, Flyway 13.12.1 (core and PostgreSQL module), pgJDBC
42.7.14, and JUnit Jupiter 6.1.3. Runtime dependencies contain only what is needed
for initialization and JDBC metadata operations; there is no connection pool,
coroutine runtime, or logging binding. The application supplies its pool and logging configuration if desired.

Gradle 9.7.1 uses the 9.7 release family listed in Kotlin 2.4.21's compatibility
table. The JDK 25 toolchain is used for compilation and test execution. Kotlin and
Java target JVM 25 bytecode, so applications require Java 25 or newer. No toolchain
download plugin is required; install JDK 25 locally if it is not already available.

Relevant upstream contracts:

- [Kotlin/Gradle compatibility](https://kotlinlang.org/docs/gradle-configure-project.html)
- [Gradle/JDK compatibility](https://docs.gradle.org/current/userguide/compatibility.html)
- [PostgreSQL machine-readable server versions](https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-VERSION)
- [Flyway concurrent migration](https://documentation.red-gate.com/flyway/reference/usage/frequently-asked-questions)
- [Flyway PostgreSQL locking](https://github.com/flyway/flyway/blob/flyway-13.12.1/flyway-database/flyway-database-postgresql/src/main/java/org/flywaydb/database/postgresql/PostgreSQLAdvisoryLockTemplate.java)
- [Flyway schema creation and retries](https://github.com/flyway/flyway/blob/flyway-13.12.1/flyway-core/src/main/java/org/flywaydb/core/internal/command/DbSchemas.java)
- [PostgreSQL row locks and deadlock avoidance](https://www.postgresql.org/docs/18/explicit-locking.html)
- [PostgreSQL transaction isolation](https://www.postgresql.org/docs/18/transaction-iso.html)
- [Official PostgreSQL container layout](https://hub.docker.com/_/postgres)

Milestone 3 should add physical record storage and atomic batched insertion using
these reservations, with correctness tests for commit, rollback, and visibility
before introducing consumers.
