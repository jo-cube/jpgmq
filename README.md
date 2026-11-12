# jpgmq

An embedded Kotlin/JVM messaging library backed by PostgreSQL. Applications supply
an ordinary JDBC `DataSource`; PostgreSQL is the storage and coordination system.
Requires **JDK 25 and PostgreSQL 18+**.

Use jpgmq when an application already runs PostgreSQL and needs durable partitioned
messaging without operating a separate broker. The library runs in application
processes; database capacity, connection budgets and storage maintenance determine
its operating envelope. It does not implement Kafka's wire protocol or replace a
Kafka cluster's independent storage/compute capacity.

- Transactional synchronous and bounded asynchronous batch publishing.
- Partition-local offsets, deterministic key routing, binary payloads and repeated headers.
- Poll-based consumer groups with sticky balanced assignments, leases, fencing and manual commits.
- Window-based retention, incremental keyed compaction, explicit bootstrap and recovery.
- Embedded storage maintenance coordinated across application instances.
- OpenTelemetry API instrumentation and trace propagation; application-owned SDK/agent and SLF4J binding.

Publishing is atomic across a batch's logical partitions. Rollbacks leave neither
records nor allocated offsets. A higher offset cannot become committed before an
earlier pending publication on the same partition. Consumption is **at least once**:
restarts and rebalances can replay uncommitted work. External side effects are not
made atomic with progress, and exactly-once processing is not provided.

## Installation

The library is [MIT licensed](LICENSE) and not yet published to a remote registry. Build a
local Maven repository with JDK 25:

```sh
./gradlew publishToMavenLocal -Dmaven.repo.local="$PWD/build/local-maven" --warning-mode fail
```

In an independent Kotlin/JVM application, configure the absolute repository path:

```kotlin
repositories {
    maven { url = uri("/absolute/path/to/jpgmq/build/local-maven") }
    mavenCentral()
}
dependencies {
    implementation("io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT")
}
kotlin { jvmToolchain(25) }
```

Kotlin 2.4.21 is the tested compiler; use a compatible compiler for its Kotlin
metadata. The artifact declares its standard library, coroutines and database
runtime dependencies transitively. Supply your own connection pool and optionally
an SLF4J backend and OpenTelemetry SDK/agent. The [independent application](examples/consumer)
demonstrates pooled startup, publishing, durable consumption, restart, fencing
recovery and bootstrap using only the published JAR. See [distribution and release
requirements](docs/distribution.md).

## Initialize and publish

```kotlin
import jpgmq.*
import java.time.Duration

Jpgmq.start(dataSource).use { maintenance ->
    val topic = dataSource.connection.use { connection ->
        connection.autoCommit = false
        try {
            Jpgmq.createTopic(connection, TopicConfig(
                "events", partitionCount = 4, retention = Duration.ofDays(7),
            )).also { connection.commit() }
        } catch (failure: Throwable) {
            connection.rollback()
            throw failure
        }
    }

    val publisher = Publisher(dataSource, topic)
    val result = publisher.publish(PublishRecord(
        value = "created".toByteArray(), key = "account-42".toByteArray(),
        headers = listOf(Header("kind", "event".toByteArray())),
    ))
    val results = publisher.publish(listOf(
        PublishRecord("updated".toByteArray(), key = "account-42".toByteArray()),
        PublishRecord(null, key = "account-42".toByteArray()), // tombstone
    ))
    runApplication(topic)
}
```

`start` initializes the dedicated `jpgmq` schema with Flyway and returns a closeable
maintenance handle. Retain it for the application lifetime and close it before the
DataSource. `initialize(dataSource)` performs migration-only startup for tools/tests.
Both support concurrent startup; neither closes the DataSource. An optional coroutine
scope can parent the maintenance lifecycle without transferring ownership of that scope.
Startup needs database CREATE permission or an owned, pre-created empty `jpgmq`
schema. Runtime operations need ownership of their schema objects; no extensions
or server tuning are required.

Topic names are unique and configuration is fixed. Repeated creation returns the
same identity if configuration matches, or fails on conflict. `retention=null` means
unlimited history. Logical partitions are independent of physical storage windows.

Non-null keys use **MurmurHash3 x86_32, seed 0**, mapped as
`Integer.remainderUnsigned(hash, partitionCount)`. Null keys round-robin from a randomized
per-publisher starting partition. An explicit `partition` overrides routing.
Keys/values/headers are borrowed until synchronous `publish` returns; keep them stable.

Inside a coroutine, asynchronous batching accepts individual records with backpressure:

```kotlin
AsyncPublisher(dataSource, topic).use { publisher ->
    val pending = records.map { publisher.submit(it) }
    publisher.flush()
    val results = pending.map { it.await() }
}
```

Defaults are 512 records, 1 MiB or 10 ms per batch; accepted/in-flight work is bounded
to 4,096 records and 8 MiB. One worker uses at most one publishing connection.
Borrow buffers from the start of `submit` until rejection or receipt completion.
`shutdown`/`close` drain; `abort` requests cancellation. Cancelling `await` does not
withdraw accepted work. See [async ownership, ordering and failure contracts](docs/async-publishing.md).

`PublicationException.outcome` distinguishes known rollback (`NOT_COMMITTED`), a lost
commit response (`UNKNOWN`), and acknowledged commit followed by cleanup failure
(`COMMITTED`, with results). There are no automatic publication retries. Inspect and
recover ambiguous outcomes before deciding whether to retry.

## Consume and commit

```kotlin
val group = GroupConfig("billing", InitialOffset.EARLIEST)
Consumer(dataSource, topic, group).use { consumer ->
    while (running) {
        val batch = consumer.poll() // 256 records, 1 MiB, up to 100 ms idle wait
        process(batch.records)
        consumer.commit(batch)
    }
}
```

A group belongs to one topic with matching configuration across members. `LATEST`
(the default) initializes at the committed end on first successful initialization;
`EARLIEST` uses the replay floor. Reassignment resumes durable progress.

One delivery batch may be outstanding. Commits acknowledge its exclusive next-offset
boundaries atomically across partitions; processing exceptions never commit progress.
A batch may become stale during processing and then fails fencing safely. Within each
partition, records are ordered and cursors follow original offsets across gaps.
There is no cross-partition order or snapshot guarantee. A first oversized record is
returned alone so byte limits cannot stall progress.

Membership heartbeats continue during application processing. No connection or ownership
lock is held across that processing or poll waits. Use one foreground caller per
consumer; another thread may close it. Terminal failures require closing and creating
a new instance. See [consumer lifecycle, failures and explicit reset](docs/consumers.md).

## Compacted state, bootstrap and recovery

Set `compacted=true` in `TopicConfig` for keyed state. Null keys are rejected; a null
value is a tombstone. The latest live value survives indefinitely. Consumers merge
a keyed base and the recent log in original offset order. Compaction preserves current
keyed state, not every historical event or intermediate deletion side effect.
Use finite retention to enable compaction and source reclamation. With
`retention=null`, raw history and tombstones remain indefinitely.

**Continuation assumes previously materialized application state still exists.**
For reconstruction from empty state, stop all group members, clear/rebuild external
state explicitly, and start bootstrap:

```kotlin
Consumer.bootstrap(dataSource, topic, group).use { consumer ->
    do {
        val batch = consumer.poll()
        applyInPartitionOrder(batch.records)
        consumer.commit(batch) // includes empty bootstrap-completion batches
        val status = consumer.bootstrapProgress()
    } while (status.size != topic.config.partitionCount || status.values.any { !it.complete })
    // Continue normal polling on this instance if needed.
}
```

Bootstrap captures fixed partition ends and protects their required history while
publishing continues. Unfinished protection lasts one hour; explicitly call
`renewBootstrap()` well before expiry for longer rebuilds. Heartbeats do not renew it.
`resumeBootstrap` asserts that the acknowledged materialized state survived; otherwise
start a fresh empty-state rebuild. See [bootstrap protocol and validity](docs/bootstrap.md).

Non-compacted retention removes complete expired sealed windows without waiting for
lagging groups. `RetentionGapException` requires explicit reset/restart. Compacted
tombstones survive at least retention, then expiration can make old continuation
invalid: `DeletionHistoryGapException` requires a fresh bootstrap, or a deliberately
lossy latest reset. `BootstrapExpiredException` requires a fresh rebuild. None of these
failures silently resets offsets or repairs external state.

## Maintenance and operational requirements

Every `Jpgmq.start` handle participates in PostgreSQL-leased bounded topic work.
Nonempty windows rotate at one hour or 64 MiB. Maintenance compacts, reclaims expired
windows and tombstones, and releases expired bootstrap protections. Idle cycles wait
five seconds; productive cycles wait 100 ms. Empty topics do not continually create
windows. Observe `isRunning`, `lastFailure`, `completedTasks` and SLF4J logs.

Supply independent clean connections, bounded pool acquisition/network timeouts and
capacity for foreground traffic plus up to two connections per active maintenance
handle and consumer. Close library lifecycles before the source. No connection pool,
logging backend, telemetry SDK/exporter or external maintenance service is bundled.
The fixed maintenance budget is not a promise of sustained capacity at any input rate.

Technical contracts: [schema and transaction architecture](docs/architecture.md),
[compaction/reclamation](docs/compaction.md), [tombstone validity](docs/tombstone-expiration.md),
[maintenance](docs/maintenance.md), and [observability](docs/observability.md).

## Build and validate

The wrapper uses Gradle 9.7.1; Kotlin 2.4.21 targets JVM 25 for all source sets.

```sh
./gradlew assemble                 # no database required
./gradlew test                     # unit tests
# Durable disposable PostgreSQL, including version-rejection checks on PostgreSQL 17:
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew clean build compileBenchmarkKotlin --warning-mode fail
python3 scripts/validate-distribution.py # local publication + independent application
python3 scripts/validate-agent.py  # optional real Java-agent integration check
git diff --check
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Always clean up Compose, including after failures. Default `compose.yaml` alone uses
tmpfs for exploratory runs; the override uses a disposable durable disk-backed volume
with ordinary PostgreSQL settings. Reserved project: `jpgmq-test`; loopback ports
55432/55433, configurable via `JPGMQ_TEST_PORT`/`JPGMQ_TEST_OLD_PORT` for both Gradle
and Compose. Test credentials are `postgres`/`jpgmq-test`. Fixtures create/drop isolated
databases and non-superuser owners; administrator credentials only manage fixtures
and inject faults. Tests fail rather than skip if PostgreSQL is unavailable.

Flyway resources are under `jpgmq/db/migration/`, starting with `V1__initial_schema.sql`.
Stop existing workers before applying pending migrations; mixed-version access is
unsupported. Schema changes use new versioned migrations rather than editing an
applied migration. Keep all application instances on the same library version.
Reports are under `build/reports/tests/`; `.editorconfig` specifies formatting
and compiler warnings fail validation.

See [bounded benchmark commands and observations](benchmarks/README.md) and
[mixed-workload/agent evidence](benchmarks/resilience.md). Performance reports are
dated workload observations, not current query-count or production-capacity guarantees.

For an executable public lifecycle example, run `./gradlew acceptanceExample` with
Compose running. The [bounded pool-backed acceptance study](benchmarks/acceptance.md)
separates short saturation bursts from sustained offered rates, maintenance costs,
and default polling trade-offs; its profiles are opt-in.

For throughput-oriented workloads, see the [sustained delivery measurements](benchmarks/sustained.md).
Existing producer batch and consumer poll limits can amortize SQL and durable commits;
longer buffering or polling delays alone do not ensure higher throughput.
Recorded rates depend on PostgreSQL hardware, payload size, batching, key churn and
maintenance workload. Candidate persistence, larger keyspaces and long-run vacuum
behavior remain capacity considerations; the [storage study](benchmarks/storage-amplification.md)
shows finite-cycle reuse, not an indefinite storage bound.
