package example

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.github.jocube.jpgmq.AsyncPublisher
import io.github.jocube.jpgmq.Consumer
import io.github.jocube.jpgmq.GroupConfig
import io.github.jocube.jpgmq.Header
import io.github.jocube.jpgmq.InitialOffset
import io.github.jocube.jpgmq.Jpgmq
import io.github.jocube.jpgmq.OwnershipLostException
import io.github.jocube.jpgmq.PublishRecord
import io.github.jocube.jpgmq.Publisher
import io.github.jocube.jpgmq.Topic
import io.github.jocube.jpgmq.TopicConfig
import kotlinx.coroutines.runBlocking
import java.sql.Connection
import java.time.Duration
import javax.sql.DataSource

fun main(args: Array<String>) = runBlocking {
    val phase = args.singleOrNull()
    require(phase in setOf("seed", "resume")) { "Use seed on an empty database, then resume in a new JVM." }
    check(Jpgmq::class.java.protectionDomain.codeSource.location.path.endsWith(".jar"))
    HikariDataSource(HikariConfig().apply {
        jdbcUrl = checkNotNull(System.getenv("JPGMQ_JDBC_URL")) { "Set JPGMQ_JDBC_URL." }
        username = checkNotNull(System.getenv("JPGMQ_DB_USER")) { "Set JPGMQ_DB_USER." }
        password = checkNotNull(System.getenv("JPGMQ_DB_PASSWORD")) { "Set JPGMQ_DB_PASSWORD." }
        maximumPoolSize = 8
        minimumIdle = 0
        connectionTimeout = 5_000
        validationTimeout = 1_000
        addDataSourceProperty("connectTimeout", "5")
        addDataSourceProperty("socketTimeout", "10")
    }).use { source ->
        source.connection.use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT rolsuper, rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname=current_user").use { rows ->
                    check(rows.next() && (1..3).none(rows::getBoolean)) { "Run this example as an ordinary database owner." }
                }
            }
        }
        if (phase == "seed") Jpgmq.initialize(source) // Optional migration-only startup; start also initializes.
        Jpgmq.start(source).use {
            val topic = transaction(source) {
                Jpgmq.createTopic(it, TopicConfig("events", 2, retention = Duration.ofDays(7)))
            }
            val group = GroupConfig("workers", InitialOffset.EARLIEST)
            if (phase == "seed") {
                Publisher(source, topic).publish(listOf(record("one", 0), record("two", 1)))
                AsyncPublisher(source, topic).use { publisher ->
                    val receipts = listOf("three", "four", "five").mapIndexed { i, value ->
                        publisher.submit(record(value, i % 2))
                    }
                    publisher.flush()
                    check(receipts.map { it.await() }.size == 3)
                }
                Consumer(source, topic, group).use { consumer ->
                    check(consumer.poll(wait = Duration.ZERO).records.size == 5)
                    // Simulate an interrupted processing attempt: leave progress uncommitted.
                }
            } else {
                Consumer(source, topic, group).use { consumer ->
                    val batch = consumer.poll(wait = Duration.ZERO)
                    check(batch.records.map { String(it.value!!) }.toSet() == setOf("one", "two", "three", "four", "five"))
                    check(batch.records.all { it.headers == listOf(Header("kind", byteArrayOf(0, -1))) })
                    consumer.commit(batch)
                    consumer.commit(batch) // An unchanged successful acknowledgement is idempotent.
                }
                Consumer(source, topic, group).use { check(it.poll(wait = Duration.ZERO).records.isEmpty()) }
                fencingRecovery(source, topic, group)
                val positions = transaction(source) { Jpgmq.resetOffsets(it, group.name, setOf(0, 1), InitialOffset.LATEST) }
                check(positions.values.sum() == 7L)
                bootstrap(source)
            }
        }
        // Library shutdown must leave the caller's pool usable and release all loans.
        check(!source.isClosed && source.hikariPoolMXBean.activeConnections == 0)
        source.connection.use { check(it.isValid(1)) }
    }
    println("Independent $phase passed: published JAR, PostgreSQL resources, progress and pool ownership.")
}

private fun fencingRecovery(source: DataSource, topic: Topic, group: GroupConfig) {
    Publisher(source, topic).publish(listOf(record("fenced-0", 0), record("fenced-1", 1)))
    Consumer(source, topic, group).use { earlier ->
        val stale = earlier.poll(wait = Duration.ZERO)
        check(stale.records.size == 2)
        Consumer(source, topic, group).use {
            // Joining transfers one partition. The complete old batch must now fail atomically.
            try {
                earlier.commit(stale)
                error("A revoked batch unexpectedly committed.")
            } catch (_: OwnershipLostException) {
                println("Ownership changed during processing; stop and replay uncommitted work safely.")
            }
        }
    }
    Consumer(source, topic, group).use { recovered ->
        val batch = recovered.poll(wait = Duration.ZERO)
        check(batch.records.map { String(it.value!!) }.toSet() == setOf("fenced-0", "fenced-1"))
        recovered.commit(batch)
    }
}

private fun bootstrap(source: DataSource) {
    val topic = transaction(source) { Jpgmq.createTopic(it, TopicConfig("state", 2, true, Duration.ofDays(7))) }
    Publisher(source, topic).publish(listOf(
        PublishRecord("old".toByteArray(), "a".toByteArray(), partition = 0),
        PublishRecord(null, "a".toByteArray(), partition = 0),
        PublishRecord("new".toByteArray(), "b".toByteArray(), partition = 1),
    ))
    val state = mutableMapOf<Pair<Int, String>, String>() // Fresh bootstrap means explicitly empty application state.
    Consumer.bootstrap(source, topic, GroupConfig("state-workers")).use { consumer ->
        for (attempt in 1..20) {
            val batch = consumer.poll(wait = Duration.ZERO)
            batch.records.forEach { record ->
                val key = record.partition to String(record.key!!)
                if (record.value == null) state.remove(key) else state[key] = String(record.value!!)
            }
            consumer.commit(batch) // Includes explicit completion batches even if empty.
            val progress = consumer.bootstrapProgress()
            if (progress.size == 2 && progress.values.all { it.complete }) {
                check(state == mapOf((1 to "b") to "new"))
                return
            }
        }
        error("Bootstrap did not complete within the bounded example.")
    }
}

private fun record(value: String, partition: Int) = PublishRecord(
    value.toByteArray(), headers = listOf(Header("kind", byteArrayOf(0, -1))), partition = partition,
)

private fun <T> transaction(source: DataSource, action: (Connection) -> T): T = source.connection.use { connection ->
    connection.autoCommit = false
    try { action(connection).also { connection.commit() } }
    catch (error: Throwable) {
        try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
        throw error
    }
}
