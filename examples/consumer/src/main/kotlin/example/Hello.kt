package example

import io.github.jocube.jpgmq.*
import java.time.Duration
import javax.sql.DataSource

fun hello(pool: DataSource) {
    Jpgmq.initialize(pool)
    val topic = pool.connection.use { Jpgmq.createTopic(it, TopicConfig("greetings", 1)) }
    Publisher(pool).use { it.publish(PublishRecord(topic, "hello".toByteArray())) }
    val config = ConsumerConfig("printer") { autoOffsetReset = AutoOffsetReset.EARLIEST }
    Consumer(pool, config).use { reader ->
        reader.subscribe(topic)
        val batch = reader.poll(Duration.ZERO)
        println("Received greeting at offset ${batch.single().offset}")
        reader.commit(batch)
    }
}
