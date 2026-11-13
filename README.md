# jpgmq

jpgmq is a Kotlin messaging library that stores and coordinates work in PostgreSQL.
It runs inside your application: supply a JDBC `DataSource`, publish records to
partitioned topics, and consume them in groups with explicit durable acknowledgements.
There is no separate broker to deploy.

It is useful when PostgreSQL is already part of your system and you want durable
messaging with a modest operational footprint. It offers Kafka-style partitioned
logs and keyed compaction, without the Kafka wire protocol or a separate cluster's
independent storage capacity. Database hardware, connection budgets and maintenance
work remain part of application capacity planning.

## Getting started

Use **JDK 25 and PostgreSQL 18+**. Kotlin 2.4.21 is the tested compiler. The first
public version is planned as `io.github.jo-cube:jpgmq:0.1.0-alpha.1`. Until it is
published to Maven Central, use a local snapshot:

```sh
./gradlew publishToMavenLocal -Dmaven.repo.local="$PWD/build/local-maven"
```

Then add it to your application's Gradle build:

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

Supply a bounded connection pool with clean, writable READ COMMITTED connections
and sensible acquisition/network timeouts. The database role must own jpgmq's
objects and be able to create its schema, or own a pre-created empty `jpgmq`
schema. Runtime operation needs no superuser, extensions or server tuning.

This example publishes an order event and acknowledges a consumed batch:

```kotlin
import io.github.jocube.jpgmq.Consumer
import io.github.jocube.jpgmq.GroupConfig
import io.github.jocube.jpgmq.InitialOffset
import io.github.jocube.jpgmq.Jpgmq
import io.github.jocube.jpgmq.PublishRecord
import io.github.jocube.jpgmq.Publisher
import io.github.jocube.jpgmq.TopicConfig
import java.time.Duration
import javax.sql.DataSource

fun processOrders(dataSource: DataSource) {
    Jpgmq.start(dataSource).use {
        val topic = dataSource.connection.use { connection ->
            connection.autoCommit = false
            try {
                Jpgmq.createTopic(connection, TopicConfig(
                    "orders", partitionCount = 4, retention = Duration.ofDays(7),
                )).also { connection.commit() }
            } catch (failure: Throwable) {
                connection.rollback()
                throw failure
            }
        }

        Publisher(dataSource, topic).publish(PublishRecord(
            value = "order-42:confirmed".toByteArray(), key = "order-42".toByteArray(),
        ))
        Consumer(dataSource, topic, GroupConfig("billing", InitialOffset.EARLIEST)).use { consumer ->
            val batch = consumer.poll()
            batch.records.forEach { record -> println(record.value?.decodeToString()) }
            consumer.commit(batch)
        }
    }
}
```

Keep the `start` handle for the application lifetime. It initializes storage and
runs bounded maintenance, coordinated with other instances through PostgreSQL.
Close consumers, async publishers and maintenance before closing your pool; jpgmq
never closes the caller's `DataSource`. The [independent example](examples/consumer/README.md)
includes a pool, asynchronous batching, restart, fencing recovery and bootstrap.

## Delivery and state

A publication batch commits records and partition-local offsets atomically, including
batches spanning partitions. Rollback leaves neither records nor allocated offsets.
Consumer groups share partitions with leased, generation-fenced ownership. Records
are ordered within each logical partition; manual batch commits persist exclusive
next offsets. No database transaction or ownership lock spans application processing.

Delivery is **at least once**. Restarts and rebalances may replay uncommitted work,
and a batch can lose ownership while processing. External effects should tolerate
replay; jpgmq does not provide exactly-once application processing or automatic retries
of uncertain commits. See [publishing](docs/publishing.md) and
[consuming and recovery](docs/consuming.md) for ownership and failure contracts.

Compacted topics retain the latest value per binary key, scoped to a logical
partition. Null values are tombstones; null keys are rejected. `compactionLag` controls
when sealed history can fold; latest values survive indefinitely. Tombstones also
survive indefinitely unless `tombstoneRetention` explicitly allows expiration.
Continuation assumes acknowledged application state still exists. Rebuilding from
empty state requires [explicit bootstrap](docs/bootstrap.md); a cursor alone cannot
restore it. Expired history fails explicitly rather than silently resetting progress.

Maintenance rotates nonempty windows, compacts and reclaims eligible storage, expires
deletion history and releases abandoned bootstrap protections. It does not wait
indefinitely for inactive consumers. Applications supply their SLF4J backend and
OpenTelemetry SDK or agent; [observability](docs/observability.md) needs no library-owned
exporter or telemetry threads.

## Development

Use the Gradle wrapper; Just provides optional command aliases:

```sh
just verify
```

See [development and contribution guidance](docs/development.md), the
[documentation index](docs/README.md), and [performance methodology and evidence](benchmarks/README.md).
Reported rates are finite workload observations, dependent on batching, payloads,
PostgreSQL hardware and maintenance—not production capacity promises.

Licensed under the [MIT License](LICENSE).
