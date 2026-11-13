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
just verify                                # disposable PostgreSQL, full build + publication check
# Or manage the database lifecycle explicitly:
just postgres-up
just check
just publication-check
python3 scripts/validate-agent.py           # sampled, unsampled and disabled agent modes
git diff --check
just postgres-down
```

The equivalent full Gradle command is
`./gradlew clean build compileBenchmarkKotlin --warning-mode fail`.
`just integration-test` runs only the PostgreSQL suite. Provisioning is separate
from execution; tests fail instead of skipping when the database is unavailable.
`just verify` owns its disposable Compose lifecycle and removes it on success or
failure. For individually invoked commands, always run `just postgres-down`, including
after failures. The project name `jpgmq-test` and loopback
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
V1 is the initial public schema. After the first alpha is published, schema changes
must use new migrations; never edit the released baseline.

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
`maven-publish` produces a thin binary JAR, sources JAR, Dokka HTML API documentation
JAR, Maven POM and Gradle module metadata with Java 25 API/runtime variants.
All JARs include `META-INF/LICENSE`.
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
summaries remain in `build/distribution/`. The five publication files (binary,
sources, API documentation, POM and module metadata) and `SHA256SUMS` are retained
under `build/distribution/release/`. Same-toolchain archive equality is not a
promise across arbitrary compiler versions or environments.

## CI and releases

GitHub Actions verifies pull requests, pushes to `main` and manual runs. It validates
the wrapper, runs the full PostgreSQL suite, and checks locally published artifacts
with the independent application. Action revisions are pinned, pull-request caches
are read-only, failure reports expire after seven days, and Compose cleanup runs
after failures. Benchmarks are opt-in and do not run on every PR.

The release workflow validates an existing tag on manual dispatch **without publishing**.
A published GitHub release additionally permits the protected `maven-central` job.
Tags must be `vMAJOR.MINOR.PATCH`, optionally with a prerelease such as `-alpha.1`.
The tag must identify the checked-out commit and belong to `main`; its version is
passed to Gradle without changing source files. Publication checks out that verified
commit and rechecks the tag before receiving credentials. It compares every
publication file with the verification job's checksums before Central staging can
register upload work, using the exact JDK version resolved during verification.
Changed bytes fail the build before upload. Verified files
are retained as the immutable `verified-publication` workflow artifact for 90 days.
Signatures and transport ZIPs can differ between attempts; the five checked
publication files cannot. A failed upload's signed bundle is also retained when created.
Concurrent runs for the same tag are serialized. The first public version is
`0.1.0-alpha.1` (`io.github.jo-cube:jpgmq:0.1.0-alpha.1`); normal checkout builds
remain `0.1.0-SNAPSHOT`. Release versions come only from the tag/property, so no
source-version edits are needed. Once available, applications use `mavenCentral()`
and the alpha coordinate; the standalone example selects it with
`-PjpgmqVersion=0.1.0-alpha.1`.

A local release-shaped check also makes no upload requests:

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
python3 scripts/validate-distribution.py --version 0.1.0-alpha.1
./gradlew verifyReleaseArtifacts -PreleaseVersion=0.1.0-alpha.1 \
  -PreleaseChecksums=build/distribution/release/SHA256SUMS --warning-mode=fail
```

With PostgreSQL running, the latter builds and consumes that version from the local
repository. Normal builds configure no Central upload target. Only the explicit
`-PpublishRelease=true` path enables the Vanniktech publishing integration and signing;
it requires a non-snapshot `releaseVersion`, the validated `releaseChecksums` manifest
and nonempty publishing/signing properties before configuring upload tasks.

Before enabling remote publication, protect `main` and require `CI / verify`. Create
the GitHub environment `maven-central` with required reviewers and deployment rules
restricted to release tags (`v*`). Verify control of `io.github.jo-cube` in Central,
and configure these **environment secrets**:

- `MAVEN_CENTRAL_USERNAME` and `MAVEN_CENTRAL_PASSWORD`: Publisher Portal token credentials.
- `SIGNING_KEY`: ASCII-armored private signing key with its public key distributed.
- `SIGNING_PASSWORD`: the signing key's passphrase.

These account/environment settings cannot be established by a repository workflow.
Missing credentials fail publication configuration; Central must still validate
namespace ownership and signatures. Consult the
[artifact requirements](https://central.sonatype.org/publish/requirements/),
[namespace verification](https://central.sonatype.org/register/namespace/) and
[token instructions](https://central.sonatype.org/publish/generate-portal-token/).

After review, merge to `main`, observe its successful CI, tag that exact commit,
and manually dispatch release validation for the tag. Then deliberately publish its
GitHub release as a **pre-release**, review the verified files and approve the
`maven-central` deployment. Creating a tag or manually validating it does not publish.

If publication fails, inspect the Central Portal deployment and workflow logs before
approving a retry. An uploaded deployment may still be validating or publishing even
when Actions reports failure. Complete an existing validated deployment in the Portal;
wait for one already publishing, and do nothing if it is published. Drop a failed
unpublished deployment only after diagnosing it. The Gradle plugin starts a new
deployment; it does not resume an existing one. Prefer reusing the retained signed
bundle through the Portal if an upload must be repeated. Only when there is no pending or
published deployment should a retry use **Re-run failed jobs**, retaining the original
verification outputs. Do not re-run all jobs to replace the verified files: the named
artifact is not overwritten. The checksum gate rejects a changed rebuild, including
toolchain-dependent changes. If source or artifact bytes must change, choose a new
version and tag; if retained evidence has expired, do not reconstruct it blindly.
Central versions are immutable; never reuse a released version or move its tag.
Keep credentials out of source control. Candidate persistence,
larger-keyspace capacity and long-run vacuum behavior are nonblocking research
areas; they do not justify claiming an indefinite capacity or storage bound.
