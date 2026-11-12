# Distribution and pre-release checks

Coordinates: `io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT`. The group follows the repository
owner's GitHub namespace. Recommended first public version: `0.1.0-alpha.1`;
the current snapshot has no published compatibility contract. No remote repository
or credentials are configured, and nothing is automatically uploaded.

## Artifacts and requirements

JDK 25 is the minimum runtime and bytecode target. Kotlin 2.4.21 is the tested
consumer/compiler version. PostgreSQL 18+ supplies storage, locks and coordination;
no extension, privileged monitoring or server configuration is required. The role
must own jpgmq's objects and have database CREATE permission for first schema
creation, or own a pre-created empty `jpgmq` schema. Stop all workers before schema
updates; mixed-version access is unsupported.

The standard Gradle `maven-publish` Java component provides:

- A thin `jpgmq-<version>.jar`, containing library classes, Kotlin metadata, Flyway
  resources under `jpgmq/db/migration/` and `META-INF/LICENSE`.
- A matching `-sources.jar` with Kotlin sources and license for IDE navigation.
- A Maven POM with license, developer and SCM metadata, and Gradle module metadata
  with Java 25 API/runtime variants and a sources variant.

Coroutines and the Kotlin standard library are API dependencies. Flyway core,
SLF4J API and OpenTelemetry API are implementation dependencies; the PostgreSQL
Flyway module and JDBC driver are runtime dependencies. All resolve transitively.
No SDK, exporter, agent, logging backend, pool, benchmark or test framework is
bundled or imposed. Applications choose their pool, SLF4J binding and telemetry
SDK/agent. See [observability](observability.md).

This uses Gradle's [Maven publication](https://docs.gradle.org/current/userguide/publishing_maven.html)
and [variant metadata](https://docs.gradle.org/current/userguide/publishing_gradle_module_metadata.html)
conventions. Gradle 9 produces reproducible archives by default; the validation
script compares rebuilt library/source JARs under the same toolchain. This does
not promise byte identity across compiler versions or arbitrary environments.

## Local validation

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew clean build compileBenchmarkKotlin --warning-mode fail
python3 scripts/validate-distribution.py
git diff --check
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The distribution script invokes `publishToMavenLocal` with
`-Dmaven.repo.local=<checkout>/build/local-maven`, leaving the user's normal
`~/.m2` repository untouched. An ordinary unredirected `./gradlew publishToMavenLocal`
is also supported. See the [independent application](../examples/consumer/README.md)
for startup, cross-process replay, explicit acknowledgements, ownership-loss
recovery and bootstrap. It checks both Gradle metadata and POM-only consumption.
Inspect `build/distribution/summary.json` and logs after running. Always clean up
Compose after failures. No performance suite is part of distribution validation.

## Before remote publication

The local artifact is suitable for pre-release application evaluation. A remote
release still needs the maintainer to select the registry and verify control of
the namespace. For Maven Central, obtain a verified namespace, Publisher Portal
user token and signing identity; configure them through the chosen standard
publication tooling outside version control. Do not put credentials in examples.
Central also requires documentation artifacts, signatures and checksums; the
current source JAR/POM are prepared, but documentation-JAR generation and remote
upload/signing configuration are deliberately deferred. See the authoritative
[artifact requirements](https://central.sonatype.org/publish/requirements/),
[namespace verification](https://central.sonatype.org/register/namespace/) and
[token instructions](https://central.sonatype.org/publish/generate-portal-token/).

Choose `0.1.0-alpha.1`, update the build/example/validation coordinates together,
rerun local consumption and correctness checks, review the staged changes, then
prepare a signed remote release explicitly. Do not imply an artifact is available
from Maven Central until it has actually been published and resolved there.

Candidate persistence, higher-rate/larger-keyspace capacity and long-run vacuum
behavior remain nonblocking investigation areas, not throughput guarantees. The
[sustained throughput](../benchmarks/sustained.md),
[maintenance capacity](../benchmarks/maintenance-capacity.md) and
[storage amplification](../benchmarks/storage-amplification.md) reports distinguish
offered rates, acknowledgement, observation intervals and storage media. No
exactly-once processing, arbitrary external-state restoration or indefinite
steady-state storage bound is claimed.
