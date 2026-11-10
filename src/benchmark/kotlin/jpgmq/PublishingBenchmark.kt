package jpgmq

import org.postgresql.ds.PGSimpleDataSource
import java.lang.management.ManagementFactory
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.util.Locale
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

object PublishingBenchmark {
    private data class Scenario(val batch: Int, val partitions: Int, val writers: Int, val mode: String)
    private data class WriterResult(val messages: Long, val latencies: List<Long>, val finished: Long)

    @JvmStatic
    fun main(args: Array<String>) {
        val seconds = args.getOrNull(0)?.toInt() ?: 2
        val trials = args.getOrNull(1)?.toInt() ?: 3
        require(seconds > 0 && trials > 0)
        val name = "jpgmq_bench_${UUID.randomUUID().toString().replace("-", "")}"
        val admin = source("postgres")
        admin.connection.use { it.createStatement().use { statement -> statement.execute("CREATE DATABASE $name") } }
        try {
            val source = source(name)
            Jpgmq.initialize(source)
            source.connection.use { monitor ->
                println("JVM ${System.getProperty("java.version")}, max heap ${Runtime.getRuntime().maxMemory()}")
                println(text(monitor, "SELECT version()"))
                for (setting in listOf("fsync", "synchronous_commit", "full_page_writes", "shared_buffers", "wal_level")) {
                    println("$setting=${text(monitor, "SHOW $setting")}")
                }
                val warm = createTopic(source, "warmup", 8)
                source.connection.use { physical ->
                    val publisher = Publisher(leaseSource(source, physical), warm)
                    val records = records(Scenario(256, 8, 1, "keyed"), 0)
                    repeat(50) { publisher.publish(records) }
                }
                val scenarios = listOf(
                    Scenario(1, 1, 1, "contended"), Scenario(32, 1, 1, "contended"),
                    Scenario(256, 1, 1, "contended"), Scenario(1024, 1, 1, "contended"),
                    Scenario(1, 1, 4, "contended"), Scenario(32, 1, 4, "contended"),
                    Scenario(256, 1, 4, "contended"), Scenario(32, 4, 4, "independent"),
                    Scenario(256, 4, 4, "independent"), Scenario(256, 8, 4, "null-keys"),
                    Scenario(256, 8, 4, "keyed"),
                )
                val output = Path.of("build", "benchmarks", "publishing.csv")
                Files.createDirectories(output.parent)
                Files.newBufferedWriter(output).use { csv ->
                    val header = "batch,partitions,writers,mode,trial,messages,msg_per_sec,p50_ms,p95_ms,wal_bytes_per_msg,lock_waiter_pct,io_waiter_pct,lwlock_waiter_pct,gc_ms"
                    csv.appendLine(header)
                    println(header)
                    for ((scenarioIndex, scenario) in scenarios.withIndex()) {
                        for (trial in 1..trials) {
                            val topic = createTopic(source, "case_${scenarioIndex}_$trial", scenario.partitions)
                            val row = measure(source, monitor, topic, scenario, trial, seconds)
                            csv.appendLine(row)
                            csv.flush()
                            println(row)
                            if (scenarioIndex == scenarios.lastIndex && trial == trials) {
                                monitor.createStatement().use { it.execute("ANALYZE jpgmq.topic_${topic.id}") }
                                val plan = query(monitor, "EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) SELECT record_offset,value FROM jpgmq.topic_${topic.id} WHERE partition_id=0 AND record_offset>=100 ORDER BY record_offset LIMIT 100")
                                Files.writeString(output.parent.resolve("read-plan.txt"), plan)
                                println(plan)
                            }
                        }
                    }
                }
            }
        } finally {
            admin.connection.use { it.createStatement().use { statement -> statement.execute("DROP DATABASE $name WITH (FORCE)") } }
        }
    }

    private fun measure(source: DataSource, monitor: Connection, topic: Topic, scenario: Scenario, trial: Int, seconds: Int): String {
        val executor = Executors.newFixedThreadPool(scenario.writers)
        val ready = CountDownLatch(scenario.writers)
        val start = AtomicLong()
        val barrier = CyclicBarrier(scenario.writers + 1) { start.set(System.nanoTime()) }
        val warmupBatches = 20
        try {
            val futures = List(scenario.writers) { writer ->
                executor.submit(Callable {
                    source.connection.use { physical ->
                        physical.createStatement().use { it.execute("SET application_name='jpgmq-benchmark'") }
                        val publisher = Publisher(leaseSource(source, physical), topic)
                        val records = records(scenario, writer)
                        repeat(warmupBatches) { publisher.publish(records) }
                        ready.countDown()
                        barrier.await(30, TimeUnit.SECONDS)
                        val latencies = ArrayList<Long>()
                        val deadline = start.get() + TimeUnit.SECONDS.toNanos(seconds.toLong())
                        while (System.nanoTime() < deadline) {
                            val before = System.nanoTime()
                            publisher.publish(records)
                            latencies.add(System.nanoTime() - before)
                        }
                        WriterResult(latencies.size.toLong() * scenario.batch, latencies, System.nanoTime())
                    }
                })
            }
            check(ready.await(30, TimeUnit.SECONDS)) { "Benchmark workers did not become ready" }
            val walBefore = text(monitor, "SELECT pg_current_wal_insert_lsn()::text")
            val gcBefore = gcTime()
            barrier.await(30, TimeUnit.SECONDS)
            val waits = LongArray(3)
            var samples = 0L
            monitor.prepareStatement("""
                SELECT count(*) FILTER (WHERE wait_event_type='Lock'),
                       count(*) FILTER (WHERE wait_event_type='IO'),
                       count(*) FILTER (WHERE wait_event_type='LWLock')
                FROM pg_stat_activity WHERE datname=current_database() AND application_name='jpgmq-benchmark'
            """.trimIndent()).use { statement ->
                while (futures.any { !it.isDone }) {
                    statement.executeQuery().use { result ->
                        result.next()
                        for (i in 0..2) waits[i] += result.getLong(i + 1)
                    }
                    samples++
                    Thread.sleep(50)
                }
            }
            val results = futures.map { it.get(30, TimeUnit.SECONDS) }
            val count = results.sumOf { it.messages }
            val latency = results.flatMap { it.latencies }.sorted()
            check(count > 0)
            val wal = text(monitor, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '$walBefore'::pg_lsn)").toDouble()
            val gc = gcTime() - gcBefore
            val expected = count + scenario.writers.toLong() * warmupBatches * scenario.batch
            check(text(monitor, "SELECT count(*) FROM jpgmq.topic_${topic.id}").toLong() == expected)
            check(text(monitor, "SELECT sum(next_offset) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}").toLong() == expected)
            val elapsed = (results.maxOf { it.finished } - start.get()) / 1e9
            fun percentile(fraction: Double): Double = latency[((latency.size - 1) * fraction).toInt()] / 1e6
            fun waitPercent(index: Int): Double = waits[index] * 100.0 / (samples * scenario.writers)
            return String.format(Locale.ROOT,
                "%d,%d,%d,%s,%d,%d,%.0f,%.3f,%.3f,%.1f,%.1f,%.1f,%.1f,%d",
                scenario.batch, scenario.partitions, scenario.writers, scenario.mode, trial, count, count / elapsed,
                percentile(0.50), percentile(0.95), wal / count, waitPercent(0), waitPercent(1), waitPercent(2), gc)
        } finally {
            executor.shutdownNow()
            check(executor.awaitTermination(30, TimeUnit.SECONDS))
        }
    }

    private fun records(scenario: Scenario, writer: Int): List<PublishRecord> {
        val value = ByteArray(256).also { java.util.Random(42).nextBytes(it) }
        val headers = listOf(Header("kind", ByteArray(8) { it.toByte() }))
        return List(scenario.batch) { index ->
            val key = if (scenario.mode == "null-keys") null else ByteArray(16) { (index * 31 + it).toByte() }
            val partition = when (scenario.mode) {
                "contended" -> 0
                "independent" -> writer
                else -> null
            }
            PublishRecord(value, key, headers, partition)
        }
    }

    // Each writer leases its own real connection repeatedly; the harness closes it after the trial.
    private fun leaseSource(delegate: DataSource, physical: Connection): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection = Proxy.newProxyInstance(
            Connection::class.java.classLoader, arrayOf(Connection::class.java),
        ) { _, method, args ->
            if (method.name == "close") null else try {
                method.invoke(physical, *(args ?: emptyArray()))
            } catch (error: InvocationTargetException) {
                throw error.cause!!
            }
        } as Connection
    }

    private fun source(database: String): PGSimpleDataSource = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1"))
        setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt() ?: 55432))
        databaseName = database
        user = "postgres"
        password = "jpgmq-test"
        connectTimeout = 5
        socketTimeout = 30
    }

    private fun createTopic(source: DataSource, name: String, partitions: Int): Topic = source.connection.use { connection ->
        connection.autoCommit = false
        Jpgmq.createTopic(connection, TopicConfig(name, partitions)).also { connection.commit() }
    }

    private fun text(connection: Connection, sql: String): String = query(connection, sql).trim()

    private fun query(connection: Connection, sql: String): String = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { result ->
            buildString { while (result.next()) appendLine(result.getString(1)) }
        }
    }

    private fun gcTime(): Long = ManagementFactory.getGarbageCollectorMXBeans().sumOf { it.collectionTime.coerceAtLeast(0) }
}
