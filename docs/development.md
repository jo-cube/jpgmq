# Development and contribution

Use JDK 25, the checked-in Gradle wrapper and Docker Compose. Kotlin 2.4.21 targets
Java 25 throughout production, tests, benchmarks and the independent example.
Just is optional: its recipes only delegate to Gradle, Compose and validation scripts.
No global Gradle installation or application database administration is needed.

## Repository map

| Location | Responsibility |
| --- | --- |
| `src/main/kotlin/io/github/jocube/jpgmq/` | Public API and internal protocols in one cohesive Kotlin namespace |
| `src/main/resources/jpgmq/db/migration/` | Canonical initial PostgreSQL schema |
| `src/test/` | Pure Kotlin contracts, routing, encoding and visibility checks |
| `src/integrationTest/` | Real PostgreSQL transaction, concurrency, failure and lifecycle tests |
| `src/benchmark/` | Bounded pooled delivery, maintenance/storage measurements and agent validation |
| `examples/consumer/` | Independent application resolving the published artifact |
| `scripts/` | Distribution and real-agent checks |
| `benchmarks/` | Maintained performance instructions and representative measured evidence |

SQL objects and telemetry use `jpgmq`; Kotlin imports use `io.github.jocube.jpgmq`.
Do not mechanically replace schema names when changing source packages. Internal
types stay Kotlin `internal`; no repository/service framework separates a few SQL
operations. Runtime-created topic parents, physical windows and compacted bases
belong to the application schema owner.

## Build and test

```sh
./gradlew assemble                         # no database required
./gradlew test --warning-mode fail          # unit tests
just postgres-up                           # disposable durable PostgreSQL 18 and 17
just check                                 # build, all tests, benchmark compilation
just publication-check                     # local artifacts + separate application JVMs
python3 scripts/validate-agent.py           # sampled, unsampled and disabled agent modes
git diff --check
just postgres-down
```

The equivalent full Gradle command is
`./gradlew clean build compileBenchmarkKotlin --warning-mode fail`.
`just integration-test` runs only the PostgreSQL suite. Provisioning is separate
from execution; tests fail instead of skipping when the database is unavailable.
Always clean up Compose after failures. The project name `jpgmq-test` and loopback
ports 55432/55433 are reserved for one run at a time. `JPGMQ_TEST_PORT` and
`JPGMQ_TEST_OLD_PORT` override both Compose and fixture ports.

The Compose override uses a disposable disk-backed volume with ordinary PostgreSQL
durability. Default `compose.yaml` uses tmpfs for exploratory measurements. Both use
pinned images and leave fsync, synchronous commit and full-page writes enabled.
Test credentials are `postgres` / `jpgmq-test`. Administrators create/drop isolated
databases and ordinary owners and inject selected faults; library operations use
the owners without superuser, CREATE DATABASE/ROLE, replication or bypass-RLS rights.
Tests also cover an owned schema with database CREATE revoked. No extension or
server tuning is required. Gradle/Docker caches are reusable; do not remove them as
routine cleanup or touch unrelated databases, containers or volumes.

Flyway packages only `jpgmq/db/migration/V1__initial_schema.sql`. It directly creates
the final schema and invoker-rights provisioning functions. The active-window foreign
key is deferred because topic and first-window identities are circular. That is a
schema invariant, not upgrade machinery. Test fresh initialization, rollback and
concurrent startup whenever schema SQL changes. Never use baseline/repair to hide
an unexpected schema or checksum mismatch. Stop workers before schema changes;
mixed-version access is unsupported.

## Making changes

Keep public contracts smaller than their implementations. Update the canonical
application guide and focused behavior tests when changing ownership, failure,
cancellation, batching, cursor or lifecycle behavior. The [architecture](internals/architecture.md)
and [storage](internals/storage.md) guides own synchronization reasoning; link them
instead of repeating SQL mechanics in every guide.

Prefer explicit transaction barriers, latches and backend fault injection to arbitrary
sleeps. Preserve the tests proving commit ordering, snapshot consistency, fencing,
bootstrap qualification and ambiguous-outcome recovery. Do not fold distinct
transaction helpers together unless their ownership and cleanup contracts match.
Avoid new abstractions, dependencies or configuration without a concrete requirement.
`.editorconfig` defines formatting and compiler warnings fail validation.

Measure material hot-path changes with one relevant [bounded workload](../benchmarks/README.md).
The default `just bench-quick` is a small sync/async delivery smoke run, not a capacity
test. High-write profiles are opt-in. Record media, duration, warmup, final drain,
budgets and complete acknowledgement accounting; do not add machine-specific
performance thresholds to correctness tests. Generated reports live under `build/`.

## Local distribution

Coordinates are `io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT`. Standard Gradle
`maven-publish` produces a thin binary JAR, sources JAR, Maven POM and Gradle module
metadata with Java 25 API/runtime variants. Both JARs include `META-INF/LICENSE`.
Coroutines and Kotlin stdlib are API dependencies; Flyway core, SLF4J API and
OpenTelemetry API are implementation dependencies. The PostgreSQL driver and Flyway
PostgreSQL module are runtime dependencies. No SDK, exporter, agent, logging backend,
pool or test/benchmark dependency is imposed on library applications.

```sh
./gradlew publishToMavenLocal -Dmaven.repo.local="$PWD/build/local-maven"
python3 scripts/validate-distribution.py
```

The script leaves the user's normal `~/.m2` repository alone. It checks metadata,
dependency scopes, bytecode, canonical migration bytes, sources/license packaging
and identical rebuilt JAR hashes under the same toolchain. The independent application
runs in separate JVMs against one ordinary-owner fixture, using Gradle metadata then
POM-only resolution. It checks publishing, replay, durable commits, fencing recovery,
bootstrap and caller-pool ownership. Fixtures are removed in `finally`; logs and
summaries remain in `build/distribution/`. Same-toolchain archive equality is not a
promise across arbitrary compiler versions or environments.

## Release prerequisites

Recommended first public version: `0.1.0-alpha.1`. Choose the registry and verify
namespace ownership before configuring remote publication. For Maven Central,
prepare a verified namespace, Portal user token, signing identity, documentation
artifact and checksums. The source JAR/POM are ready; remote upload/signing and
documentation-JAR generation are deliberately not configured. Consult the
[artifact requirements](https://central.sonatype.org/publish/requirements/),
[namespace verification](https://central.sonatype.org/register/namespace/) and
[token instructions](https://central.sonatype.org/publish/generate-portal-token/).

Update build, example and validation coordinates together, rerun local acceptance,
then explicitly prepare the chosen remote release. Keep credentials out of source
control. No Gradle task uploads to a remote registry. Candidate persistence,
larger-keyspace capacity and long-run vacuum behavior are nonblocking research
areas; they do not justify claiming an indefinite capacity or storage bound.
