# jpgmq

Publish an order and its event in one PostgreSQL transaction. Let billing
and shipping replay the history independently. Each service can share
partitions across workers and save results with progress.

Use this Kotlin and Java library when PostgreSQL already holds your data
and has room for the writes, storage and connections. A queue table is
simpler when workers delete finished jobs. Choose Kafka for its clients,
connectors or independent broker scaling.

**Pre-release.** API and schema can change. Start this checkout on an
empty database. [Check compatibility before upgrading](docs/troubleshooting.md#a-new-version).

## First message

Use JDK 25, a writable PostgreSQL 18+ primary at READ COMMITTED and a JDBC
`DataSource` with finite connection and checkout timeouts. See the
[HikariCP setup](examples/consumer/src/main/kotlin/example/Main.kt).
Use an owner here. [Separate roles](docs/production.md#database-rights)
in production.

Run `./gradlew publishToMavenLocal -Dmaven.repo.local="$PWD/build/local-maven"`.
In Gradle add `maven { url = uri("/absolute/path/to/jpgmq/build/local-maven") }`
and `mavenCentral()` to `repositories`, then
`implementation("io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT")` to `dependencies`.
Once `0.1.0-alpha.1` ships, use that version from Maven Central.

Call `hello(pool)`. Expect `Received greeting at offset 0`, then offset 1
on the next run.

```kotlin
import io.github.jocube.jpgmq.*
import java.time.Duration
import javax.sql.DataSource

fun hello(pool: DataSource) {
    Jpgmq.initialize(pool)
    val topic = Jpgmq.createTopic(pool, TopicConfig("greetings", 1))
    Publisher(pool).use { it.publish(PublishRecord(topic, "hello".toByteArray())) }
    val config = ConsumerConfig("printer") { autoOffsetReset = AutoOffsetReset.EARLIEST }
    Consumer(pool, config).use { reader ->
        reader.subscribe(topic)
        val batch = reader.poll(Duration.ZERO)
        println("Received greeting at offset ${batch.single().offset}")
        reader.commit(batch)
    }
}
```

## A service loop

Use a fresh reader, a shared publisher and two opened `DELETE` topics.
Import `java.sql.SQLException` for the retry loop.
Here orders contain short UTF-8 IDs. Set `stopping` (an `AtomicBoolean`)
and call `reader.wakeup()` to stop.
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

## Rules the compiler does not check

- Create topics as owner. Use `openTopic` in services. Keep handles open
  and close them before the pool.
- Delivery is **at least once** in partition order. Never skip a batch and
  commit a later one. Keep polling after empty results.
- Use only `db` inside the block. On an uncertain commit **poll again**.
  Outside effects can repeat. Make them safe to repeat.
- Investigate repeated SQL failures. Stop for expiry or data loss.
  Age retention defaults to seven days. Slow readers cannot prevent expiry.
- Check every `SendFuture`, even after `flush`. A lost publish reply can
  mean a duplicate on retry. Use durable storage and synchronous commits.

## Coming from Kafka

| Kafka | jpgmq |
|---|---|
| ProducerRecord, send | `PublishRecord(topic, key, value)` takes bytes. `send` batches. `publish` waits or joins your transaction. No producer deduplication or cross-system atomicity. |
| Subscribe, assign | Subscribe once to opened topics. No manual `assign`. One owner per partition per group. Give each process its own group to read everything. |
| Rebalance | Listeners run on poll or close. Commit even if you store offsets yourself. A handover can wait `maxPollInterval` for outstanding work. |
| ConsumerRecord | `timestamp` is database append time. Put event time in a header or value. |
| commitSync, seek | No automatic commit or `commitAsync`. Plain `commit(batch)` covers earlier polls. A seek saves immediately and invalidates all batches. |
| auto.offset.reset | New positions default to `LATEST`. Use `EARLIEST` in tests. Expiry requires a decision. |
| delete, compact, compact with delete | `DELETE`, `COMPACT`, `COMPACT_DELETE`. Null values delete only on compacted topics. |
| Brokers | PostgreSQL provides replication. No Kafka wire protocol. |

[Publish with SQL](docs/publishing.md) · [Consume](docs/consuming.md) ·
[Rebuild](docs/rebuilding.md) · [Inspect](docs/looking-inside.md) ·
[When something is wrong](docs/troubleshooting.md) · [All guides](docs/README.md)
