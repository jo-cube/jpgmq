# jpgmq

Publish an order and its event in one PostgreSQL transaction. Let billing
and shipping replay the history independently. Each service can share
partitions across workers and save results with progress.

Use this Kotlin and Java library when PostgreSQL already holds your data
and has room for the writes, storage and connections. A queue table is
simpler when workers delete finished jobs. Choose Kafka for its clients,
connectors or independent broker scaling.

**Pre-release.** API and schema can change. Start this checkout on an
empty database. [There is no upgrade from this checkout](docs/troubleshooting.md#a-new-version).

## First message

Use JDK 25, Gradle 9.7.1 and an empty database on a writable PostgreSQL
18+ primary at READ COMMITTED. For this example log in as the ordinary
user who owns that database. `initialize` creates the `jpgmq` schema.
[Separate setup and application roles](docs/production.md#database-rights)
in production.

1. From the jpgmq checkout run `./gradlew publishToMavenLocal -Dmaven.repo.local="$PWD/build/local-maven"`.
2. In an empty project create `settings.gradle.kts` with `rootProject.name = "hello"`.
   Put the following in `build.gradle.kts`. Replace the path with your
   checkout’s absolute path. Once `0.1.0-alpha.1` ships, use that version
   from Maven Central and remove the local repository.

```kts
plugins {
    kotlin("jvm") version "2.4.21"
    application
}
repositories {
    maven { url = uri("/absolute/path/to/jpgmq/build/local-maven") }
    mavenCentral()
}
dependencies {
    implementation("io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT")
    implementation("com.zaxxer:HikariCP:7.1.0")
    implementation("org.slf4j:slf4j-api:2.0.20")
    runtimeOnly("org.slf4j:slf4j-simple:2.0.20")
}
application { mainClass = "example.HelloKt" }
```

3. Save this as `src/main/kotlin/example/Hello.kt`. For Java copy
   [Hello.java](examples/consumer/src/main/java/example/Hello.java) to
   `src/main/java/example/Hello.java`, remove the `kotlin("jvm")` line
   and set `mainClass` to `"example.Hello"`.

```kotlin
package example

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.github.jocube.jpgmq.*
import java.time.Duration
import javax.sql.DataSource

fun poolConfig() = HikariConfig().apply {
    jdbcUrl = System.getenv("JPGMQ_JDBC_URL")
    username = System.getenv("JPGMQ_DB_USER")
    password = System.getenv("JPGMQ_DB_PASSWORD")
    maximumPoolSize = 5
    connectionTimeout = 5000 // milliseconds to borrow
    addDataSourceProperty("connectTimeout", "5") // seconds to connect
    addDataSourceProperty("socketTimeout", "35") // seconds per read
    addDataSourceProperty("options", "-c statement_timeout=30000")
}

fun main() {
    HikariDataSource(poolConfig()).use { hello(it) }
}

fun hello(pool: DataSource) {
    Jpgmq.initialize(pool)
    val topic = Jpgmq.createTopic(pool, TopicConfig("greetings", 1))
    Publisher(pool).use { it.publish(PublishRecord(topic, "hello".toByteArray())) }
    val config = ConsumerConfig("printer") { autoOffsetReset = AutoOffsetReset.EARLIEST }
    Consumer(pool, config).use { reader ->
        reader.subscribe(topic)
        val batch = reader.poll(Duration.ZERO)
        for (record in batch) println("Received greeting at offset ${record.offset}")
        reader.commit(batch)
    }
}
```

4. Set `JPGMQ_JDBC_URL` (for example `jdbc:postgresql://localhost:5432/shop`),
   `JPGMQ_DB_USER` and `JPGMQ_DB_PASSWORD` in the environment.
   Run `gradle run` in the project. Expect `Received greeting at offset 0`,
   then offset 1 on the next run. A new group defaults to `LATEST` and
   starts after all existing messages. `EARLIEST` includes the greeting we just wrote.

## A service loop

Open `orders` and `invoices` as `DELETE` topics (they keep history by age).
Give each worker a fresh `Consumer` and share a `Publisher`. Each order
contains a short UTF-8 ID. To stop, set the `AtomicBoolean` flag `stopping`
and call `reader.wakeup()`. Import `java.sql.SQLException` for retries.
That catch includes `CommitException` and `PublicationException`.
A bad order that keeps failing publication will retry forever.
See the full [Kotlin](examples/consumer/src/main/kotlin/example/Forward.kt)
and [Java](examples/consumer/src/main/java/example/Forward.java) functions.

```kotlin
reader.subscribe(orders)
while (!stopping.get()) {
    try {
        val batch = reader.poll(Duration.ofSeconds(1))
        reader.commit(batch) { db ->
            val bills = batch.map { order ->
                val id = requireNotNull(order.value).decodeToString()
                PublishRecord(invoices, order.key, "Invoice for $id".toByteArray())
            }
            publisher.publish(db, bills)
        }
    } catch (_: WakeupException) {
        continue
    } catch (error: SQLException) {
        if (error is ExpiredMessagesException || error is DataLossException) throw error
        System.err.println(error)
        Thread.sleep(1000)
    }
}
```

## What you can rely on

- **Order within a partition.** Equal non-null key bytes go to the same
  partition unless you override routing. Readers see its append order.
  There is no order across partitions.
- **At least once.** Each group saves the next offset to read per partition.
  A crash before acknowledgement can repeat a delivery. After another
  member takes ownership (a takeover), the previous owner cannot advance
  that position.
- **One transaction.** SQL through `db` and the position commit together.
  Even after a lost reply, those changes count once as the group advances.
  Deliberate replay can run it again. Calls to other systems can repeat.
- **Limited history.** By default cleanup can empty a whole log table
  seven days after it closes, even for slow readers. If unread history
  expires, `ExpiredMessagesException` reports the partition and missing
  range until you decide how to resume.
  [Compaction](docs/rebuilding.md) deliberately replaces older values per key.
- **Durability follows PostgreSQL.** Use durable storage and synchronous
  commits. [Failover to an asynchronous replica](docs/production.md#crash-and-failover)
  can lose confirmed messages, positions and SQL results and reuse offsets.

## Rules the compiler does not check

- Create topics as schema owner. Services call `openTopic`. Keep the
  publisher and consumer objects (handles) open between calls. Close
  them before the pool. Bound connection and checkout waits.
- Keep polling after empty results. Never drop a batch and commit a later
  one. Use only `db` in the block and make outside actions safe to repeat.
- After an [uncertain consumer commit](docs/troubleshooting.md#the-result-is-unknown),
  discard the batch and poll again. Investigate repeated SQL errors.
  For a [bad order](docs/troubleshooting.md#a-message-always-fails) use
  `processOrders`. Stop on expiry or `DataLossException` (the saved or
  requested position is beyond the end of the log).
- Check every `SendFuture`, even after `flush`. A lost publish reply can
  mean a duplicate on retry.

## Coming from Kafka

| Kafka | jpgmq |
|---|---|
| ProducerRecord, send | `PublishRecord(topic, key, value)` takes bytes. `send` batches. `publish` waits or joins your transaction. No producer deduplication or cross-system atomicity. |
| Subscribe, assign | Subscribe once to opened topics. No manual `assign`. One owner per partition per group. Give each process its own group to read everything. |
| Rebalance | Listeners run on poll or close. Commit to tell jpgmq the work is done, even if you also store offsets. Otherwise a waiting member may wait `maxPollInterval` for the partition. |
| ConsumerRecord | `timestamp` is database append time. Put event time in a header or value. |
| commitSync, seek | No automatic commit or `commitAsync`. Plain `commit(batch)` covers earlier polls. A seek saves immediately and invalidates all batches. |
| auto.offset.reset | Applies only where no position exists. Use `EARLIEST` in tests. |
| delete, compact, compact with delete | `DELETE`, `COMPACT`, `COMPACT_DELETE`. Null values delete only on compacted topics. |
| Brokers | PostgreSQL provides replication. No Kafka wire protocol. |

For a complete example, [follow one order through two processes](examples/consumer/README.md).
It saves the order and event together, commits billing results with progress
and rebuilds a price map on restart.

[Publish with SQL](docs/publishing.md) · [Consume](docs/consuming.md) ·
[Rebuild](docs/rebuilding.md) · [Inspect](docs/looking-inside.md) ·
[Production and grants](docs/production.md#database-rights) ·
[When something is wrong](docs/troubleshooting.md) · [All guides](docs/README.md)
