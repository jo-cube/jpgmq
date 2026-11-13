# Independent Kotlin application

Public imports use `io.github.jocube.jpgmq`. This is a separate Gradle build. It resolves `io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT`
from a local Maven repository, without project dependencies, source directories,
friend paths or library test fixtures. HikariCP and the logging backend are
application choices; coroutines, pgJDBC and Flyway arrive through jpgmq.

Run the complete disposable smoke test from the repository root with JDK 25:

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
python3 scripts/validate-distribution.py
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The script publishes locally under `build/local-maven`, checks packaging and Maven
dependency scopes, and compares rebuilt JAR hashes. It creates one small database
and an ordinary owner, runs `seed` and `resume` in different JVMs, then drops both
fixture objects even on failure. Logs and a summary are in `build/distribution`.
Administrator access is only used to create/drop this fixture, never by jpgmq.

To run against your own **empty disposable database**, publish locally first and
set `JPGMQ_JDBC_URL`, `JPGMQ_DB_USER`, and `JPGMQ_DB_PASSWORD`. The role must own the
database or an empty `jpgmq` schema and must not have superuser/role/database-creation
privileges for this smoke test. Then, from the repository root:

```sh
./gradlew -p examples/consumer run --args=seed --warning-mode fail
./gradlew -p examples/consumer run --args=resume --warning-mode fail
```

`seed` initializes/starts maintenance, creates a two-partition topic, publishes five
records synchronously/asynchronously and leaves a polled batch uncommitted.
`resume` verifies replay, commits durably, restarts at the committed end, rejects
an outstanding batch after a second member forces reassignment, and replays that
uncommitted work. It also exercises explicit reset and empty-state compacted
bootstrap, then verifies the caller's pool remains usable after library shutdown.
The harness uses `-PpomOnly` on the second run to check Maven POM-only resolution;
normal Gradle consumption uses module metadata. `-PjpgmqRepository=/path/to/repo`
can select another local repository. To validate the planned alpha coordinate locally,
run `python3 scripts/validate-distribution.py --version 0.1.0-alpha.1`; it selects that
version for both application processes. Normal builds use the local snapshot.

Fencing recovery requires idempotent application work: database ownership does not
undo external effects performed before revocation. A bootstrap explicitly starts
from empty application state; durable progress cannot restore that state for you.
This example tests API/distribution behavior, not throughput or retention timing.
