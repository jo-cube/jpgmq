# jpgmq

An embedded Kotlin/JVM library for PostgreSQL 18+. Applications supply a JDBC
`DataSource`; PostgreSQL provides storage and coordination.

Milestone 1 provides database version validation and Flyway-managed initialization.
Publishing, consumers, offsets, retention, and compaction are not implemented yet.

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
SQL migration records the schema's purpose with a schema comment; it creates no
messaging tables. Migrations are packaged under `jpgmq/db/migration` to keep them
separate from an application's migrations.

Repeated calls validate history and apply pending migrations. Independent application
instances can initialize concurrently: Flyway coordinates migration execution using
PostgreSQL advisory locks and retries races during initial schema creation. This is
not one atomic transaction around the whole startup operation: the schema and history
table can remain after a failed migration, while the failed transactional SQL migration
is rolled back. Correct the cause and retry. Database errors and Flyway validation or
migration errors propagate; unsupported database/version checks throw
`IllegalStateException`. Initialization never baselines or repairs existing history.
Reserve `jpgmq` for this library; a nonempty schema without history is refused.

## Build and validate

Requires an installed JDK 21 toolchain and Docker with Compose. Gradle can run on
JDK 21 or newer. No system Gradle installation is needed;
the wrapper pins Gradle 9.7.1 and verifies its distribution checksum.

```sh
./gradlew assemble                 # compile and package, no database required
./gradlew test                     # unit tests (none needed by this milestone)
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
transactional migration rollback, retry, and connection/source ownership.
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
for initialization; there is no connection pool, coroutine runtime, or logging
binding. The application supplies its pool and logging configuration if desired.

Gradle 9.7.1 uses the 9.7 release family listed in Kotlin 2.4.21's compatibility
table. The Java 21 toolchain keeps the library and tests compatible with Java 21,
even when Gradle runs on a newer development JDK. No toolchain download plugin is
required; install JDK 21 locally if it is not already available.

Relevant upstream contracts:

- [Kotlin/Gradle compatibility](https://kotlinlang.org/docs/gradle-configure-project.html)
- [Gradle/JDK compatibility](https://docs.gradle.org/current/userguide/compatibility.html)
- [PostgreSQL machine-readable server versions](https://www.postgresql.org/docs/18/functions-info.html#FUNCTIONS-VERSION)
- [Flyway concurrent migration](https://documentation.red-gate.com/flyway/reference/usage/frequently-asked-questions)
- [Flyway PostgreSQL locking](https://github.com/flyway/flyway/blob/flyway-13.12.1/flyway-database/flyway-database-postgresql/src/main/java/org/flywaydb/database/postgresql/PostgreSQLAdvisoryLockTemplate.java)
- [Flyway schema creation and retries](https://github.com/flyway/flyway/blob/flyway-13.12.1/flyway-core/src/main/java/org/flywaydb/core/internal/command/DbSchemas.java)
- [Official PostgreSQL container layout](https://hub.docker.com/_/postgres)

Subsequent milestones should start with the transactional partition/offset schema
and atomic batched publishing, with PostgreSQL correctness tests before consumers.
