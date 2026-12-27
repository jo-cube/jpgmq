package example

import io.github.jocube.jpgmq.*
import java.sql.Connection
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
                Publisher(pool).use { it.publish(listOf("1", "0", "2").map { n -> PublishRecord(topic, n.toByteArray()) }) }
                val stop = AtomicBoolean()
                var attempts = 0
                fun handle(c: Connection, order: ConsumerRecord) {
                    if (order.offset == 1L) check(++attempts <= 2)
                    val n = order.value!!.decodeToString(throwOnInvalidSequence = true).toInt()
                    c.prepareStatement("INSERT INTO accepted_orders VALUES (?)").use {
                        it.setInt(1, n)
                        it.executeUpdate()
                    }
                    if (order.offset == 2L) stop.set(true)
                }
                Consumer(pool, ConsumerConfig(name) { autoOffsetReset = AutoOffsetReset.EARLIEST }).use { reader ->
                    if (name == "java") Forward.processOrders(reader, topic, stop, ::handle)
                    else processOrders(reader, topic, stop, ::handle)
                    check(reader.committed(TopicPartition(topic, 0)) == 3L && attempts == 2)
                }
                sql.executeQuery("SELECT array_agg(n ORDER BY n)::text FROM accepted_orders").use {
                    check(it.next() && it.getString(1) == "{1,2}")
                }
                sql.executeQuery("SELECT source_offset, reason FROM rejected_orders WHERE topic_id=${topic.id}").use {
                    check(it.next() && it.getLong(1) == 1L && it.getString(2) == "SQLSTATE 23514" && !it.next())
                }
                sql.executeUpdate("DELETE FROM accepted_orders")
            }
        }
    }
}
