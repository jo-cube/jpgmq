# jpgmq

Kotlin/JVM library for partitioned, at-least-once messaging in PostgreSQL.
Read [development](docs/development.md) for local checks, packaging and release rules.
The [documentation index](docs/README.md) links the application contracts and internals.

<!-- CODEGRAPH_START -->
## CodeGraph

If the repository root contains `.codegraph/`, use `codegraph_explore` before
grep, find or file reads to locate or understand code. Name a symbol, file or
question. The shell equivalent is `codegraph explore "<symbol names or question>"`.
Use direct reads for unindexed material and gaps. Without `.codegraph/`, skip
CodeGraph entirely. Leave indexing to the user.
<!-- CODEGRAPH_END -->

## Layout

- `src/main/kotlin/io/github/jocube/jpgmq/` contains the public API and internal protocols.
- `src/main/resources/jpgmq/db/migration/` holds the Flyway schema. SQL and telemetry use `jpgmq`.
- `src/test/` covers Kotlin contracts. `src/integrationTest/` exercises real PostgreSQL transactions and failures.
- `src/benchmark/` and `benchmarks/` cover bounded performance measurements.
- `scripts/` checks distribution and instrumentation. `examples/consumer/` consumes the packaged library independently.

## Checks

Use JDK 25 and the checked-in Gradle wrapper. PostgreSQL 18+ is required at runtime.

- `./gradlew assemble` builds without PostgreSQL.
- `./gradlew test --warning-mode=fail` runs unit tests. Narrow with `--tests '*TopicConfigTest'`.
- `python3 -m unittest discover -s scripts -p 'test_*.py'` checks release rules and synthetic OpenTelemetry exports.
- `just verify` runs Python tests, a clean build with Dokka, unit and integration tests, benchmark compilation, local publication, the Kotlin/Java application and three agent modes. It owns a tmpfs Compose project and removes it on exit. Reserve `jpgmq-test` and loopback ports 55432 and 55433, or set `COMPOSE_PROJECT_NAME`, `JPGMQ_TEST_PORT` and `JPGMQ_TEST_OLD_PORT` together. Never point tests at existing application data. With dependencies and images cached use `GRADLE_OFFLINE=1 just verify`.
- For focused database checks, use `just postgres-up`, then `./gradlew integrationTest --warning-mode=fail`. Always run `just postgres-down` for a stack you started, including on failure.
- Run `git diff --check`. Follow [the benchmark guide](benchmarks/README.md) for material hot-path changes.

## Change conventions

- Follow `.editorconfig`, explicit Kotlin API mode and warnings-as-errors. Keep implementation details internal.
- Preserve atomic record and offset allocation, partition ordering, generation fencing, explicit acknowledgements and replay semantics. Respect caller ownership of pools and connections.
- Keep protocol reasoning in `docs/internals/`. Update the relevant user guide and focused behavior tests together. Prefer transaction barriers and injected faults to timing sleeps.
- Exercise fresh initialization, rollback and concurrent startup for schema changes. Never mask a Flyway mismatch with repair or baseline. Once a migration ships, add new migrations instead of editing released SQL.
- Keep local publication checks inside the checkout. Keep credentials and signing material out of source and logs.
