# jpgmq

jpgmq is a Kotlin and Java library for replayable, partitioned messages in
PostgreSQL. Publish an event in the transaction that creates an order.
Let billing and shipping read the same history at their own pace. Each
service can run several workers and save its work and progress together.

Use it when PostgreSQL already holds your data and you can afford the
extra writes, storage and connections there. A plain queue table is simpler
when one worker claims each job and deletes it. Choose Kafka when you need
its clients, connectors or a broker cluster that scales independently of
the application database.

**Pre-release.** The first public version is planned as `0.1.0-alpha.1`.
The API and schema can still change. Use an empty database for this checkout.

## First message

Use JDK 25 and a writable PostgreSQL 18+ primary at READ COMMITTED.
You supply a JDBC `DataSource` with finite connection and checkout timeouts.
The example uses a database owner for setup. In production, [separate the
roles](docs/production.md#database-rights).

Before release, run `GRADLE_OFFLINE=1 just verify` with the [development
prerequisites](docs/development.md) and cached dependencies, or `just verify`
to fetch them. This runs the [Kotlin and Java example](examples/consumer/README.md)
on disposable databases. For your own Gradle build, use the Maven repository
at `build/local-maven` in this checkout and add
`implementation("io.github.jo-cube:jpgmq:0.1.0-SNAPSHOT")`.
Once the alpha ships, use `mavenCentral()` and replace the version with `0.1.0-alpha.1`.

Call `hello(pool)` with a fresh database. The first poll normally starts at
the end. `EARLIEST` includes the greeting we just wrote.

```kotlin
import io.github.jocube.jpgmq.*
import java.time.Duration
import javax.sql.DataSource

fun hello(pool: DataSource) {
    Jpgmq.initialize(pool)
    val topic = pool.connection.use { db ->
        db.autoCommit = false
        try {
            Jpgmq.createTopic(db, TopicConfig("greetings", 1)).also { db.commit() }
        } catch (failure: Throwable) {
            db.rollback()
            throw failure
        }
    }
    Publisher(pool).use { it.publish(PublishRecord(topic, "hello".toByteArray())) }
    val config = ConsumerConfig("printer") { autoOffsetReset = AutoOffsetReset.EARLIEST }
    Consumer(pool, config).use { reader ->
        reader.subscribe(topic)
        val batch = reader.poll(Duration.ZERO)
        check(batch.isNotEmpty())
        for (record in batch) println("Received greeting at offset ${record.offset}")
        reader.commit(batch)
    }
}
```

You should see `Received greeting at offset 0`. Run it again with the same
group and it resumes at offset 1. The application owns the pool. In a service
keep handles open, poll in a loop and close the handles before the pool.

## What you can rely on

- **At least once.** A crash before acknowledgement can repeat a delivery.
  Make external effects idempotent. Each partition has its own stored order.
- **Explicit progress.** `commit(batch)` saves through that batch, including
  earlier deliveries. After a takeover the previous owner cannot advance it.
  A commit block saves SQL effects with progress in one transaction.
- **Visible gaps.** Age retention defaults to seven days. If unread history
  expires, the consumer reports the affected offsets and waits for a decision.
  Compaction deliberately replaces older values for a key.
- **Durability follows the database.** Use durable storage and synchronous
  commits. A lost reply can leave a write uncertain. Check the
  [outcome before retrying](docs/publishing.md#when-publication-fails).

## Coming from Kafka

| Kafka concept | jpgmq |
|---|---|
| Topic, partition, offset, consumer group | Same model. Partition count is fixed at creation. A group can subscribe to several topics. |
| ProducerRecord, send, flush | `PublishRecord`, `Publisher.send` and `flush`. Use `publish` for an immediate write or to join a JDBC transaction. |
| poll, ConsumerRecord, rebalance listener | `Consumer.poll` returns a `ConsumerBatch` of `ConsumerRecord`. Listeners run on poll or close. |
| commitSync, seek | `commit` is synchronous. No auto-commit. A seek saves the new position immediately. |
| auto.offset.reset | `autoOffsetReset` applies only to a new position. Expiry never resets it silently. |
| delete, compact, compact with delete | `DELETE`, `COMPACT` and `COMPACT_DELETE`. Inspect messages, keys and lag with SQL. |
| Brokers, protocol, replication, serializers | No Kafka wire protocol or broker. PostgreSQL provides replication. Applications supply bytes. |
| Idempotent producer, Kafka transactions | No producer deduplication or cross-system exactly-once guarantee. Atomic work stays within one PostgreSQL transaction. |

[Publish](docs/publishing.md) · [Consume](docs/consuming.md) ·
[Rebuild a map](docs/rebuilding.md) · [Inspect with SQL](docs/looking-inside.md) ·
[All guides](docs/README.md)
