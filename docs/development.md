# Development and contribution

Use JDK 25, the checked-in Gradle wrapper and Docker Compose. Kotlin 2.4.21 targets
Java 25 throughout production, tests, benchmarks and the independent example.
Use the offline wrapper for local checks. Start the disposable databases with
`just postgres-up`, run `./gradlew --offline check compileBenchmarkKotlin --warning-mode=fail`
and always run `just postgres-down`, including on failure. Reserve project
`jpgmq-test` and loopback ports 55432 and 55433 exclusively. Tests create
isolated databases and roles and require PostgreSQL 18 and 17. Never use
an application database. Both test servers keep their data in memory
(tmpfs), including during `just verify`. Only [durable benchmarks](../benchmarks/README.md)
explicitly add the disk-backed Compose override. For unit tests alone, use `./gradlew --offline test`.

The pre-release V1 migration lives in `src/main/resources/jpgmq/db/migration`.
Check fresh initialization, concurrent startup, rollback and validation failures.
Never repair or baseline a mismatch. Add migrations after the first release.
Follow `.editorconfig`, Kotlin explicit API mode and warnings as errors.

The release procedures below describe the distribution pipeline. Consumer
examples, distribution verification, agent validation and workflows depending
on them are unavailable until they are adapted to the current storage.

## Local distribution

Coordinates are `io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT`. Standard Gradle
`maven-publish` produces a thin binary JAR, sources JAR, Dokka HTML API documentation
JAR, Maven POM and Gradle module metadata with Java 25 API/runtime variants.
All JARs include `META-INF/LICENSE`.
Kotlin stdlib and the OpenTelemetry API are API dependencies. Flyway core, pgJDBC and SLF4J API are implementation
dependencies. The Flyway PostgreSQL module is a runtime dependency. No SDK, exporter, agent, logging backend,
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
Keep credentials out of source control.
