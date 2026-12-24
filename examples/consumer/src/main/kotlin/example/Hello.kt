package example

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
