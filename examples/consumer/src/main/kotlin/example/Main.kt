package example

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
    HikariDataSource(poolConfig()).use { pool ->
        Jpgmq.initialize(pool)
        val isSeed = mode == "seed"
        if (isSeed) seed(pool) else {
            val prices = pool.connection.use { Jpgmq.openTopic(it, "prices") }
            // Reuse the saved group with no local state in this JVM.
            check(priceTable(pool, prices, "initial-prices") == mapOf("tea" to 300))
            Publisher(pool).use { it.publish(PublishRecord(prices, "tea".toByteArray(), null)) }
            check(priceTable(pool, prices, "initial-prices").isEmpty())
            hello(pool)
            checkOrders(pool)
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
                val inserted = db.createStatement().use {
                    it.executeUpdate("INSERT INTO orders VALUES (1) ON CONFLICT (id) DO NOTHING")
                }
                if (inserted == 1) {
                    publisher.publish(db, listOf(PublishRecord(orders, "created".toByteArray())))
                }
            }
            Dispatch.createOrder(pool, publisher, orders) // Retrying the same ID adds no second event.
            val receipt = publisher.send(PublishRecord(orders, "paid".toByteArray()))
            LoggerFactory.getLogger("checkout").info("Payment stored at {}", receipt.get())
        }
        traced("dispatch") { Dispatch.ship(pool, orders) }
        publisher.publish(listOf(250, 300).map { PublishRecord(prices, "tea".toByteArray(), it.toString().toByteArray()) })
    }
    check(priceTable(pool, prices, "initial-prices") == mapOf("tea" to 300))
}

internal fun <T> DataSource.transaction(work: (Connection) -> T): T = connection.use { db ->
    db.autoCommit = false
    try {
        work(db).also { db.commit() }
    } catch (failure: Throwable) {
        try { db.rollback() } catch (rollback: Throwable) { failure.addSuppressed(rollback) }
        throw failure
    }
}

private fun traced(name: String, action: () -> Unit) {
    val span = GlobalOpenTelemetry.getOrNoop().getTracer("shop").spanBuilder(name).startSpan()
    try { span.makeCurrent().use { action() } } finally { span.end() }
}
