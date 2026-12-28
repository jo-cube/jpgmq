# Development and contribution

Use JDK 25, the checked-in Gradle wrapper, Python 3, Docker Compose and
`just`. Kotlin 2.4.21 targets Java 25 throughout. Run **`just verify`**
for the complete check. It runs the Python tests, starts PostgreSQL 18 and
17 in memory, runs a clean build with Dokka and all JVM tests, compiles
benchmarks and checks the local distribution and real Java agent. It removes
the stack and volumes on exit, including on startup or validation failure.
With all dependencies and both images cached, use `GRADLE_OFFLINE=1 just verify`.
This also prevents image pulls.

Reserve Compose project `jpgmq-test` and loopback ports 55432 and 55433.
To use a different stack, set `COMPOSE_PROJECT_NAME`, `JPGMQ_TEST_PORT` and
`JPGMQ_TEST_OLD_PORT` together. Tests create isolated databases and roles.
Never use an application database. Only [durable benchmarks](../benchmarks/README.md)
add the disk-backed override.

For focused runs use `just postgres-up`, then
`./gradlew --offline integrationTest --warning-mode=fail` and always run
`just postgres-down`, including on failure. Unit tests need only
`./gradlew --offline test --warning-mode=fail`.

Integration tests run classes in separate JVMs, one per two host
processors up to three. Each JVM runs one test at a time. Use
`--max-workers=1` to reproduce a failure with a single JVM.

The concurrent group, mixed traffic, lookup traffic, memory rebuild and
clock rollback tests use seed 29 by default. Set `JPGMQ_FAULT_SEED=random`
to draw a fresh seed per case. Repeat a case with its printed number, for
example `JPGMQ_FAULT_SEED=42 ./gradlew integrationTest --tests '*MixedTrafficTest'`.
The seed controls the random choices. Thread scheduling can still vary.

The normal suite runs one short `StormTest` round with a fresh seed. Writers,
consumers, lookups, cleanup and deletion compete on a few partitions. Each
round fails if a worker stalls for five seconds, reconciles confirmed writes and
committed effects with a journal and drops its database. Every test database checks
PostgreSQL's deadlock count, even if a caller caught the error. Keep the
default one-second `deadlock_timeout` so that PostgreSQL can flush the counter.

With the disposable stack running, repeat the failing round using the number
from the job summary or run fresh rounds for about ten minutes.

```sh
JPGMQ_FAULT_SEED=42 ./gradlew integrationTest --tests StormTest
JPGMQ_STORM_SECONDS=600 ./gradlew integrationTest --tests StormTest
```

To repeat a consumer state failure on the disposable stack, run
`./gradlew --offline integrationTest --tests '*ConsumerStateTest' -PconsumerSeeds=29`.
Use comma-separated integer seeds to extend the run. Each runs all six
subscription and listener combinations. The failure prints the seed and
numbered steps. To reduce it, keep the failing combination, remove whole
scenarios first and then remove calls, preserving the token producer and
any gates. Compare with the [state table](internals/consumer-states.md).

Quote Kotlin and Java guide blocks verbatim from the standalone example
or integration tests. `scripts/test_guides.py` allows a change of common
indentation. Both source sets compile in `just verify`.

The V1 migration in `src/main/resources/jpgmq/db/migration` is final for
0.1.0-alpha.2. The published alpha.1 has [no upgrade path](troubleshooting.md#a-new-version).
Starting with alpha.2, `Jpgmq.initialize` must upgrade the schema automatically
and preserve data. The API can still change until 1.0.
Check fresh initialization, concurrent startup, rollback and validation failures.
Never repair or baseline a mismatch. Add V2 instead of editing V1.
Start each migration with its own `SET LOCAL search_path = pg_catalog, pg_temp`.
In client SQL, including generated DDL, qualify built-in calls with `pg_catalog`
and use exact operand types or `OPERATOR(pg_catalog.*)` (with the relevant
operator), even for comparisons.

Migrations must let every supported library keep running during a rolling
upgrade. Add columns with defaults or allow nulls. Preserve names, types,
meanings and procedure signatures until no supported version needs them.
Keep both cleanup procedures owner-only by default, repeat SECURITY DEFINER
and the fixed search path on replacement. Each returns one `text[]`. In
`maintain`, alternate names and nullable values. Clients ignore unknown names.
In `cleanup_report`, return one message per element.
Check multi-table DDL for lock cycles with clients and cleanup. Automatic
passes read the cleanup clock first, explicit passes can reach it last.
The test-only V2 alters every table between passes to check open handles.
Set a local `lock_timeout` so DDL waiting on an old transaction cannot hold up
incoming work indefinitely. Starting with the release after alpha.2, run
the previous release’s example on the new schema.
Enable new topic settings only after all readers and writers support them.

Follow `.editorconfig`, Kotlin explicit API mode and warnings as errors.
`check` compares the public JVM signatures with `api/jpgmq.api`. For an intentional
change, run `./gradlew updateKotlinAbi` and review the diff.

## Local distribution

Coordinates are `io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT`. Standard Gradle
`maven-publish` produces a thin binary JAR, sources JAR, Dokka HTML API documentation
JAR, Maven POM and Gradle module metadata with Java 25 API/runtime variants.
All JARs include `META-INF/LICENSE`.
Kotlin stdlib and the OpenTelemetry API are API dependencies. Flyway core, pgJDBC and SLF4J API are implementation
dependencies. The Flyway PostgreSQL module is a runtime dependency. No SDK, exporter, agent, logging backend,
pool or test/benchmark dependency is imposed on library applications.

With the disposable stack running, `just publication-check` builds and checks
the publication without the agent. Add the agent with this command.

```sh
python3 scripts/validate-distribution.py --agent
```

Both publish only under `build/local-maven`. The validator checks POM scopes,
Gradle variants, bytecode, migration bytes, sources and licenses. It compares all
five files from two full compilations with the same toolchain, bypassing the
build cache and incremental Kotlin output. It gives the
[independent Kotlin and Java application](../examples/consumer/README.md)
a temporary Maven repository containing only the five verified files. It
compiles and runs `seed` with Gradle metadata, then recompiles and runs `resume` with
the POM alone. These JVMs share one ordinary owner's database. Unacknowledged
work must reappear and committed effects must survive. Setup and teardown
use the Compose administrator. The application has no administrator access.

`--agent` also runs the installed example in three fresh databases with
OpenTelemetry Java agent 2.33.1. Sampled, unsampled and SDK-disabled runs
check local OTLP JSON exports with JDBC instrumentation on. The SDK and
agent stay outside the application classpath. [Observability](observability.md)
explains the extra JDBC traces. `GRADLE_OFFLINE=1` also applies to the
Python validator.

Logs and summaries are in `build/distribution/`. The binary, sources,
API documentation, POM, module metadata and `SHA256SUMS` remain in
`build/distribution/release/`. Reproducibility across arbitrary compiler
versions or environments is outside this check.

## CI and releases

GitHub Actions runs four jobs in parallel for pull requests, pushes to `main`
and manual CI runs. The only required check, `CI / verify`, needs all four.

- PostgreSQL 18 and 19 each run the build, JVM suites, distribution checks,
  example and three agent modes. Both use 17 for the rejection test. Compose
  defaults to 18. Set `JPGMQ_POSTGRES_IMAGE=postgres:19.0-alpine3.24` for 19.
- Storm runs fresh rounds on PostgreSQL 18 for ten minutes.
- Release rehearsal runs the Python checks, builds the release version twice
  and compares the five files. It exercises the Central staging checks offline
  with a disposable GnuPG key, verifies all five signatures and runs both
  example phases on 18. A changed POM, a different version, a snapshot and a
  missing signature must each fail for the expected reason.

Actions are pinned. Pull-request caches are read-only. A failed job's summary
links to seven days of available reports, seeds and PostgreSQL logs, and shows
the last storm seed when present. Compose teardown runs even on failure.
Benchmarks are compiled in CI and run separately on demand.

To rehearse locally, install GnuPG, cache dependencies and images, start the
disposable stack and run the following commands. Always run `just postgres-down`
afterwards. The rehearsal uses a temporary keyring and schedules no upload.

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
GRADLE_OFFLINE=1 python3 scripts/validate-distribution.py --version 0.1.0-alpha.2 --rehearse
```

Manual release validation and a published GitHub release both require an
existing `vMAJOR.MINOR.PATCH` tag, optionally with a prerelease suffix such
as `-alpha.2`. The tag must match the checkout and point
to a commit on `main`. The validation job uses `actions: read` to require a
successful **push** run of `ci.yml` on `main` for that exact commit. A pull
request or manual CI run cannot qualify. If the lookup fails, validation stops.

Release validation uses the same distribution script with `--artifacts-only`.
It rebuilds and compares the five files without a database or test suite.
The `verified-publication` artifact holds those files and `SHA256SUMS` for
90 days. Normal builds use `0.1.0-SNAPSHOT`. Release builds pass the tag's
version as `-PreleaseVersion`. Applications use `mavenCentral()` and
`io.github.jo-cube:jpgmq:0.1.0-alpha.2`. The standalone example selects it
with `-PjpgmqVersion=0.1.0-alpha.2`.

Only the published release event can start `publish` in the `maven-central`
environment. It checks out the verified commit, rechecks the tag before
receiving credentials and uses the same resolved JDK. With `-PpublishRelease=true`,
Gradle requires a non-snapshot version, `releaseChecksums` and nonempty
publishing and signing properties. Before Central staging can register upload
work, every file must match the manifest and have a signature. Signatures and
transport ZIPs can differ between attempts. A failed upload's signed bundle
is retained when created. Concurrent runs for the same tag are serialized.

Before enabling remote publication, protect `main` and require `verify` from CI. Create
the GitHub environment `maven-central` with required reviewers and deployment rules
restricted to release tags (`v*`). Verify control of `io.github.jo-cube` in Central,
and configure the following **environment secrets**.

- `MAVEN_CENTRAL_USERNAME` and `MAVEN_CENTRAL_PASSWORD` hold the Publisher Portal token credentials.
- `SIGNING_KEY` holds the ASCII-armored private signing key. Distribute its public key.
- `SIGNING_PASSWORD` holds the signing key's passphrase.

These account/environment settings cannot be established by a repository workflow.
Missing credentials fail publication configuration. Central must still validate
namespace ownership and signatures. Consult the
[artifact requirements](https://central.sonatype.org/publish/requirements/),
[namespace verification](https://central.sonatype.org/register/namespace/) and
[token instructions](https://central.sonatype.org/publish/generate-portal-token/).

After review, merge to `main`, observe its successful CI, tag that exact commit,
and manually dispatch release validation for the tag. Wait for validation to pass.
Then publish its GitHub release as a **pre-release**. Check the commit and compare
the new run’s verified files with the manual run before approving the
`maven-central` deployment. Creating a tag or manually validating it does not publish.

If publication fails, inspect the Central Portal deployment and workflow logs before
approving a retry. An uploaded deployment may still be validating or publishing even
when Actions reports failure. Complete an existing validated deployment in the Portal;
wait for one already publishing, and do nothing if it is published. Drop a failed
unpublished deployment only after diagnosing it. The Gradle plugin starts a new
deployment. It does not resume an existing one. Prefer reusing the retained signed
bundle through the Portal if an upload must be repeated. Only when there is no pending or
published deployment should a retry use **Re-run failed jobs**, retaining the original
verification outputs. Re-running all jobs cannot replace the
named artifact. The checksum gate rejects a changed rebuild, including
toolchain-dependent changes. Choose a new version and tag if source or
artifact bytes must change or the retained evidence has expired.
Central versions are immutable. Never reuse a released version or move its tag.
Keep credentials out of source control.
