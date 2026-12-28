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
