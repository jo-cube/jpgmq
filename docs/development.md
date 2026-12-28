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
build cache and incremental Kotlin output. It compiles
the [independent Kotlin and Java application](../examples/consumer/README.md)
and runs `seed` with Gradle metadata, then recompiles and runs `resume` with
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

GitHub Actions verifies pull requests, pushes to `main` and manual runs. It validates
the wrapper and runs the suite on PostgreSQL 18 and 19. Both jobs check locally
published artifacts with the independent application and all three agent modes.
The single required check `verify` (shown as `CI / verify`) needs both jobs to pass.
Compose defaults to 18. Set `JPGMQ_POSTGRES_IMAGE=postgres:19.0-alpine3.24`
to try 19 locally. Both include PostgreSQL 17 for the rejection test.
Action revisions are pinned, pull-request caches
are read-only, failure reports expire after seven days, and Compose cleanup runs
after failures. Benchmarks are opt-in and do not run on every PR.

The release workflow uses PostgreSQL 18 to check the tagged build against the
minimum supported version. CI already covers 19 on `main`. Manual dispatch
validates an existing tag **without publishing**.
Publishing a GitHub release starts a new validation. Only that event can
start the `publish` job, which uses the `maven-central` environment.
Tags must be `vMAJOR.MINOR.PATCH`, optionally with a prerelease such as `-alpha.2`.
The tag must identify the checked-out commit and belong to `main`. Its version is
passed to Gradle without changing source files. Publication checks out that verified
commit and rechecks the tag before receiving credentials. It compares every
publication file with the verification job's checksums before Central staging can
register upload work, using the exact JDK version resolved during verification.
Changed bytes fail the build before upload. Verified files
are retained as the immutable `verified-publication` workflow artifact for 90 days.
Signatures and transport ZIPs can differ between attempts. The five checked
publication files cannot. A failed upload's signed bundle is also retained when created.
Concurrent runs for the same tag are serialized. Normal checkout builds remain
`0.1.0-SNAPSHOT`. Release versions come from the tag via `-PreleaseVersion`.
Applications use `mavenCentral()` and `io.github.jo-cube:jpgmq:0.1.0-alpha.2`.
The standalone example selects it with `-PjpgmqVersion=0.1.0-alpha.2`.

To rehearse the alpha offline without uploading, start the disposable stack with
`docker compose -f compose.yaml up -d --pull never --wait` and run these commands
from the checkout root. Cache all dependencies, including the agent, beforehand.
Always run `just postgres-down` afterwards, even on failure.

```sh
python3 -m unittest discover -s scripts -p 'test_*.py'
GRADLE_OFFLINE=1 python3 scripts/validate-distribution.py --agent --version 0.1.0-alpha.2
./gradlew --offline verifyReleaseArtifacts -PreleaseVersion=0.1.0-alpha.2 \
  -PreleaseChecksums=build/distribution/release/SHA256SUMS --warning-mode=fail
```

The second command builds the publication and runs the example and agent checks
against the local repository. The third checks the five files against the saved
checksums. Normal builds configure no Central upload target. Only the explicit
`-PpublishRelease=true` path enables the Vanniktech publishing integration and signing.
It requires a non-snapshot `releaseVersion`, the validated `releaseChecksums` manifest
and nonempty publishing/signing properties before configuring upload tasks.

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
verification outputs. Do not re-run all jobs to replace the verified files: the named
artifact is not overwritten. The checksum gate rejects a changed rebuild, including
toolchain-dependent changes. Choose a new version and tag if source or
artifact bytes must change or the retained evidence has expired.
Central versions are immutable. Never reuse a released version or move its tag.
Keep credentials out of source control.
