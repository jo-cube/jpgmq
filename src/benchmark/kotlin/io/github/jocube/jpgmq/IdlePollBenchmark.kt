package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

// Measures only empty polls, excluding initialization, warmup and membership cleanup.
internal object IdlePollBenchmark {
    fun run(label: String) {
        require(label.matches(Regex("[a-z-]+")))
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource = database.source
                maximumPoolSize = 6
                minimumIdle = 6
            }).use { pool ->
                Jpgmq.initialize(pool)
                val statements = AtomicLong()
                val source = counted(pool, statements)
                val samples = listOf(1, 4).map { members ->
                    val topic = pool.connection.use { c ->
                        c.autoCommit = false
                        Jpgmq.createTopic(c, TopicConfig("idle-$members", 8)).also { c.commit() }
                    }
                    val consumers = List(members) { Consumer(source, topic, GroupConfig("idle-$members", lease = Duration.ofDays(1))) }
                    try {
                        repeat(10) { consumers.forEach { check(it.poll(wait = Duration.ZERO).records.isEmpty()) } }
                        val startXid = scalar(pool, "SELECT pg_snapshot_xmax(pg_current_snapshot())").toLong()
                        val startWal = scalar(pool, "SELECT pg_current_wal_insert_lsn()")
                        statements.set(0)
                        val began = System.nanoTime()
                        repeat(128) { consumers.forEach { check(it.poll(wait = Duration.ZERO).records.isEmpty()) } }
                        val elapsed = System.nanoTime() - began
                        val queries = statements.get()
                        val endXid = scalar(pool, "SELECT pg_snapshot_xmax(pg_current_snapshot())").toLong()
                        val wal = scalar(pool, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$startWal')").toLong()
                        val polls = 128 * members
                        mapOf("members" to members, "polls" to polls, "xids" to endXid - startXid, "wal_bytes" to wal,
                            "statements_per_poll" to queries.toDouble() / polls, "mean_poll_ms" to elapsed / 1e6 / polls)
                    } finally { consumers.forEach(Consumer::close) }
                }
                val result = mapOf("label" to label, "server" to scalar(pool, "SHOW server_version"),
                    "durability" to scalar(pool, "SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')"),
                    "samples" to samples, "layout" to layout(pool))
                val directory = Path.of("build/benchmarks/idle")
                Files.createDirectories(directory)
                Files.writeString(directory.resolve("$label.json"), DeliveryBenchmark.json(result) + "\n")
                println("IDLE " + DeliveryBenchmark.json(result))
            }
        }
    }

    private fun scalar(source: DataSource, sql: String) = DeliveryBenchmark.scalar(source, sql)

    private fun layout(source: DataSource): List<Map<String, Any>> = listOf(256, 1024).map { bytes ->
        val topic = source.connection.use { c ->
            c.autoCommit = false
            Jpgmq.createTopic(c, TopicConfig("layout-$bytes", 8)).also { c.commit() }
        }
        val value = kotlin.random.Random(0).nextBytes(bytes)
        val startWal = scalar(source, "SELECT pg_current_wal_insert_lsn()")
        val publisher = Publisher(source, topic)
        repeat(8) { publisher.publish(List(512) { PublishRecord(value) }) }
        val relation = "jpgmq.topic_${topic.id}_w0"
        val heap = scalar(source, "SELECT pg_relation_size('$relation')").toLong()
        val indexes = scalar(source, "SELECT pg_indexes_size('$relation')").toLong()
        val total = scalar(source, "SELECT pg_total_relation_size('$relation')").toLong()
        val wal = scalar(source, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$startWal')").toLong()
        check(wal < 16L * 1024 * 1024)
        mapOf("records" to 4096, "payload_bytes" to bytes, "heap" to heap, "indexes" to indexes, "total" to total,
            "total_to_value_bytes" to total.toDouble() / (4096L * bytes), "publish_wal_bytes" to wal)
    }

    private fun counted(delegate: DataSource, count: AtomicLong): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection {
            val connection = delegate.connection
            return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
                val result = invoke(method, connection, args)
                if (method.name == "prepareStatement") {
                    Proxy.newProxyInstance(PreparedStatement::class.java.classLoader, arrayOf(PreparedStatement::class.java)) { _, call, parameters ->
                        if (call.name.startsWith("execute")) count.incrementAndGet()
                        invoke(call, result, parameters)
                    }
                } else result
            } as Connection
        }
    }

    private fun invoke(method: java.lang.reflect.Method, receiver: Any?, args: Array<out Any?>?): Any? =
        try { method.invoke(receiver, *(args ?: emptyArray())) }
        catch (error: InvocationTargetException) { throw error.cause ?: error }
}
