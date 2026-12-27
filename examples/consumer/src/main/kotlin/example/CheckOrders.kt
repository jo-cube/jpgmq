package example

import io.github.jocube.jpgmq.*
import java.sql.Connection
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

fun checkOrders(pool: DataSource) {
    pool.connection.use { db ->
        db.createStatement().use { sql ->
            sql.execute("""
                CREATE TABLE rejected_orders (
                    topic_id bigint, part integer, source_offset bigint,
                    key_bytes bytea, value_bytes bytea, reason text NOT NULL,
                    PRIMARY KEY (topic_id, part, source_offset)
                )
            """)
            sql.execute("CREATE TABLE accepted_orders (n int CHECK (n > 0))")
            for (name in listOf("kotlin", "java")) {
                val topic = Jpgmq.createTopic(pool, TopicConfig(name, 1))
                Publisher(pool).use { publisher ->
                    publisher.publish(listOf("1", "0", "2").map { n ->
                        PublishRecord(topic, "id".toByteArray(), n.toByteArray())
                    })
                }
                val stop = AtomicBoolean()
                var attempts = 0
                fun handle(c: Connection, key: ByteArray?, value: ByteArray?) {
                    check(key!!.decodeToString() == "id")
                    val n = value!!.decodeToString(throwOnInvalidSequence = true).toInt()
                    c.prepareStatement("INSERT INTO accepted_orders VALUES (?)").use {
                        it.setInt(1, n)
                        it.executeUpdate()
                    }
                }
                fun process(c: Connection, order: ConsumerRecord) {
                    if (order.offset == 1L) check(++attempts <= 2)
                    handle(c, order.key, order.value)
                    if (order.offset == 2L) stop.set(true)
                }
                for (group in listOf(name, "$name-replay")) {
                    sql.executeUpdate("DELETE FROM accepted_orders")
                    attempts = 0
                    stop.set(false)
                    Consumer(pool, ConsumerConfig(group) { autoOffsetReset = AutoOffsetReset.EARLIEST }).use { reader ->
                        if (name == "java") Forward.processOrders(reader, topic, stop, ::process)
                        else processOrders(reader, topic, stop, ::process)
                        check(reader.committed(TopicPartition(topic, 0)) == 3L && attempts == 2)
                    }
                    sql.executeQuery("SELECT array_agg(n ORDER BY n)::text FROM accepted_orders").use {
                        check(it.next() && it.getString(1) == "{1,2}")
                    }
                    sql.executeQuery("SELECT source_offset, reason FROM rejected_orders WHERE topic_id=${topic.id}").use {
                        check(it.next() && it.getLong(1) == 1L && it.getString(2) == "SQLSTATE 23514" && !it.next())
                    }
                }
                fun retry() {
                    if (name == "java") Forward.retryOrder(pool, topic.id, 0, 1, ::handle)
                    else retryOrder(pool, topic.id, 0, 1, ::handle)
                }
                try {
                    retry()
                    error("The constraint should still reject zero")
                } catch (failure: SQLException) {
                    check(failure.sqlState == "23514")
                }
                check(sql.executeUpdate("UPDATE rejected_orders SET value_bytes='3' WHERE topic_id=${topic.id}") == 1)
                retry()
                retry()
                sql.executeQuery("SELECT array_agg(n ORDER BY n)::text FROM accepted_orders").use {
                    check(it.next() && it.getString(1) == "{1,2,3}")
                }
            }
        }
    }
}
