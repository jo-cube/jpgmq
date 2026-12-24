package example

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import io.github.jocube.jpgmq.*
import io.opentelemetry.api.GlobalOpenTelemetry
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.time.Duration
import javax.sql.DataSource

fun main(args: Array<String>) {
    val mode = args.single()
    require(mode == "seed" || mode == "resume")
    val config = HikariConfig().apply {
        jdbcUrl = System.getenv("JPGMQ_JDBC_URL")
        username = System.getenv("JPGMQ_DB_USER")
        password = System.getenv("JPGMQ_DB_PASSWORD")
        maximumPoolSize = 5
    }
    HikariDataSource(config).use { pool ->
        Jpgmq.initialize(pool)
        val isSeed = mode == "seed"
        if (isSeed) seed(pool) else {
            val prices = pool.connection.use { Jpgmq.openTopic(it, "prices") }
            // Reuse the saved group with no local state in this JVM.
            check(priceTable(pool, prices) == mapOf("tea" to 300))
            Publisher(pool).use { it.publish(PublishRecord(prices, null, "tea".toByteArray())) }
            check(priceTable(pool, prices).isEmpty())
            hello(pool)
        }
        val orders = pool.connection.use { Jpgmq.openTopic(it, "orders") }
        val billing = ConsumerConfig("billing") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 2
        }
        Consumer(pool, billing).use { reader ->
            reader.subscribe(orders)
            val batch = reader.poll(Duration.ZERO)
            val states = batch.map { requireNotNull(it.value).decodeToString() }
            check(states == if (isSeed) listOf("created", "paid") else listOf("shipped"))
            reader.commit(batch) { db ->
                db.prepareStatement("INSERT INTO history(state) VALUES (?)").use { insert ->
                    for (state in states) {
                        insert.setString(1, state)
                        insert.executeUpdate()
                    }
                }
            }
            val next = reader.poll(Duration.ZERO)
            if (isSeed) check(next.single().value!!.decodeToString() == "shipped") // Leave it for resume.
            else check(next.isEmpty())
        }
        pool.connection.use { db ->
            db.createStatement().use { statement ->
                statement.executeQuery("SELECT count(*) FROM history").use { rows ->
                    check(rows.next() && rows.getInt(1) == if (isSeed) 2 else 3)
                }
            }
        }
        println("$mode completed")
    }
}

private fun seed(pool: DataSource) {
    val (orders, prices) = pool.transaction { db ->
        db.createStatement().use {
            it.execute("CREATE TABLE orders(id int PRIMARY KEY)")
            it.execute("CREATE TABLE history(state text PRIMARY KEY)")
        }
        Jpgmq.createTopic(db, TopicConfig("orders", 1)) to
            Jpgmq.createTopic(db, TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
    }
    Publisher(pool).use { publisher ->
        traced("checkout") {
            pool.transaction { db ->
                db.createStatement().use { it.executeUpdate("INSERT INTO orders VALUES (1)") }
                publisher.publish(db, listOf(PublishRecord(orders, "created".toByteArray())))
            }
            val receipt = publisher.send(PublishRecord(orders, "paid".toByteArray()))
            LoggerFactory.getLogger("checkout").info("Payment stored at {}", receipt.get())
        }
        traced("dispatch") { Dispatch.ship(pool, orders) }
        publisher.publish(listOf(250, 300).map { PublishRecord(prices, it.toString().toByteArray(), "tea".toByteArray()) })
    }
    check(priceTable(pool, prices) == mapOf("tea" to 300))
}

fun priceTable(pool: DataSource, prices: Topic): Map<String, Int> =
    Consumer(pool, ConsumerConfig("initial-prices")).use { reader ->
        require(prices.config.cleanupPolicy == CleanupPolicy.COMPACT)
        val table = mutableMapOf<String, Int>()
        reader.subscribe(prices, object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                table.clear()
                reader.seekToBeginning(reader.assignment())
            }
        })
        do {
            val batch = reader.poll(Duration.ZERO)
            check(reader.assignment().size == prices.config.partitions) { "Use a dedicated group for this snapshot." }
            for (row in batch) {
                val key = requireNotNull(row.key).decodeToString(throwOnInvalidSequence = true)
                val value = row.value
                if (value == null) table.remove(key) else table[key] = value.decodeToString().toInt()
            }
            reader.commit(batch)
        } while (!reader.isCaughtUp())
        table
    }

private fun <T> DataSource.transaction(work: (Connection) -> T): T = connection.use { db ->
    db.autoCommit = false
    try {
        work(db).also { db.commit() }
    } catch (failure: Throwable) {
        db.rollback()
        throw failure
    }
}

private fun traced(name: String, action: () -> Unit) {
    val span = GlobalOpenTelemetry.getOrNoop().getTracer("shop").spanBuilder(name).startSpan()
    try { span.makeCurrent().use { action() } } finally { span.end() }
}
