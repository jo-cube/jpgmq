package jpgmq

import org.postgresql.ds.PGSimpleDataSource
import java.lang.management.ManagementFactory
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.util.Locale
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

object ReadingBenchmark {
    private data class Scenario(val batch: Int, val payload: Int, val partitions: Int = 1, val readers: Int = 1, val writers: Int = 0)
    private data class Result(val records: Long, val queries: Long, val latencies: List<Long>, val finished: Long)
    private const val corpusPerPartition = 16_384

    @JvmStatic
    fun main(args: Array<String>) {
        val seconds = args.getOrNull(0)?.toInt() ?: 2
        val trials = args.getOrNull(1)?.toInt() ?: 3
        require(seconds > 0 && trials > 0)
        val name = "jpgmq_read_bench_${UUID.randomUUID().toString().replace("-", "")}"
        val admin = source("postgres")
        admin.connection.use { it.createStatement().use { sql -> sql.execute("CREATE DATABASE $name") } }
        try {
            val source = source(name)
            Jpgmq.initialize(source)
            source.connection.use { observer ->
                println("JVM ${System.getProperty("java.version")}; PostgreSQL ${text(observer, "SHOW server_version")}")
                val scenarios = listOf(
                    Scenario(1, 256), Scenario(32, 256), Scenario(256, 256), Scenario(1024, 256),
                    Scenario(256, 32), Scenario(256, 4096), Scenario(256, 256, 4),
                    Scenario(256, 256, 4, 4), Scenario(256, 4096, 4, 4),
                    Scenario(256, 256, 4, 4, 1),
                )
                val output = Path.of("build/benchmarks/reading.csv")
                Files.createDirectories(output.parent)
                Files.newBufferedWriter(output).use { csv ->
                    val header = "batch,payload,partitions,readers,writers,trial,records,records_per_sec,p50_ms,p95_ms,queries,queries_per_poll,reader_lock_pct,reader_io_pct,reader_lwlock_pct,published_per_sec,gc_ms"
                    csv.appendLine(header)
                    println(header)
                    for ((index, scenario) in scenarios.withIndex()) {
                        val topic = source.connection.use { connection ->
                            connection.autoCommit = false
                            Jpgmq.createTopic(connection, TopicConfig("read_case_$index", scenario.partitions)).also { connection.commit() }
                        }
                        seed(source, topic, scenario.payload)
                        observer.createStatement().use { it.execute("ANALYZE jpgmq.topic_${topic.id}") }
                        if (index == 2) writePlan(observer, topic, output.parent)
                        for (trial in 1..trials) {
                            val row = measure(source, observer, topic, scenario, seconds, trial)
                            csv.appendLine(row)
                            csv.flush()
                            println(row)
                        }
                        observer.createStatement().use { it.execute("DROP TABLE jpgmq.topic_${topic.id}") }
                    }
                }
            }
        } finally {
            admin.connection.use { it.createStatement().use { sql -> sql.execute("DROP DATABASE $name WITH (FORCE)") } }
        }
    }

    private fun seed(source: DataSource, topic: Topic, payload: Int) {
        source.connection.use { physical ->
            val publisher = Publisher(lease(source, physical, AtomicLong()), topic)
            repeat(topic.config.partitionCount) { partition ->
                val records = template(payload, partition, 1024)
                repeat(corpusPerPartition / records.size) { publisher.publish(records) }
            }
        }
    }

    private fun measure(source: DataSource, observer: Connection, topic: Topic, case: Scenario, seconds: Int, trial: Int): String {
        val start = AtomicLong()
        val ready = CountDownLatch(case.readers + case.writers)
        val barrier = CyclicBarrier(case.readers + case.writers + 1) { start.set(System.nanoTime()) }
        Executors.newFixedThreadPool(case.readers + case.writers).use { workers ->
            val readers = List(case.readers) { reader -> workers.submit(Callable {
                source.connection.use { physical ->
                    physical.createStatement().use { it.execute("SET application_name='jpgmq-read-benchmark'") }
                    val queries = AtomicLong()
                    val leased = lease(source, physical, queries)
                    val offsets = if (case.readers == 1) (0 until case.partitions).associateWith { 0L } else mapOf(reader to 0L)
                    val limits = ReadLimits(case.batch, 8L * 1024 * 1024)
                    var poller = PartitionPoller(leased, topic, offsets)
                    try {
                        repeat(8) { check(poller.poll(limits).records.isNotEmpty()) }
                        poller.close()
                        poller = PartitionPoller(leased, topic, offsets)
                        queries.set(0)
                        ready.countDown()
                        barrier.await(30, TimeUnit.SECONDS)
                        val deadline = start.get() + TimeUnit.SECONDS.toNanos(seconds.toLong())
                        var records = 0L
                        val latencies = ArrayList<Long>()
                        while (System.nanoTime() < deadline) {
                            val before = System.nanoTime()
                            val batch = poller.poll(limits)
                            if (batch.records.isEmpty()) {
                                poller.close()
                                poller = PartitionPoller(leased, topic, offsets)
                            } else {
                                records += batch.records.size
                                latencies.add(System.nanoTime() - before)
                            }
                        }
                        Result(records, queries.get(), latencies, System.nanoTime())
                    } finally {
                        poller.close()
                    }
                }
            }) }
            val writers = List(case.writers) { workers.submit(Callable {
                source.connection.use { physical ->
                    physical.createStatement().use { it.execute("SET application_name='jpgmq-read-writer'") }
                    val publisher = Publisher(lease(source, physical, AtomicLong()), topic)
                    val records = template(case.payload, 0, 256)
                    ready.countDown()
                    barrier.await(30, TimeUnit.SECONDS)
                    var count = 0L
                    val deadline = start.get() + TimeUnit.SECONDS.toNanos(seconds.toLong())
                    while (System.nanoTime() < deadline) {
                        publisher.publish(records)
                        count += records.size
                    }
                    count
                }
            }) }
            check(ready.await(60, TimeUnit.SECONDS))
            val gcBefore = gcTime()
            barrier.await(30, TimeUnit.SECONDS)
            val waits = LongArray(3)
            var samples = 0L
            observer.prepareStatement("""
                SELECT count(*) FILTER (WHERE wait_event_type='Lock'),
                       count(*) FILTER (WHERE wait_event_type='IO'),
                       count(*) FILTER (WHERE wait_event_type='LWLock')
                FROM pg_stat_activity WHERE datname=current_database() AND application_name='jpgmq-read-benchmark'
            """.trimIndent()).use { statement ->
                while (readers.any { !it.isDone } || writers.any { !it.isDone }) {
                    statement.executeQuery().use { rows ->
                        rows.next()
                        for (i in 0..2) waits[i] += rows.getLong(i + 1)
                    }
                    samples++
                    Thread.sleep(50)
                }
            }
            val results = readers.map { it.get(30, TimeUnit.SECONDS) }
            val published = writers.sumOf { it.get(30, TimeUnit.SECONDS) }
            val elapsed = (results.maxOf { it.finished } - start.get()) / 1e9
            val count = results.sumOf { it.records }
            val queries = results.sumOf { it.queries }
            val latency = results.flatMap { it.latencies }.sorted()
            check(count > 0)
            check(text(observer, "SELECT count(*) FROM jpgmq.topic_${topic.id}").toLong() ==
                text(observer, "SELECT sum(next_offset) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}").toLong())
            fun percentile(fraction: Double): Double = latency[((latency.size - 1) * fraction).toInt()] / 1e6
            fun waitPercent(index: Int): Double = waits[index] * 100.0 / (samples * case.readers)
            return String.format(Locale.ROOT,
                "%d,%d,%d,%d,%d,%d,%d,%.0f,%.3f,%.3f,%d,%.3f,%.1f,%.1f,%.1f,%.0f,%d",
                case.batch, case.payload, case.partitions, case.readers, case.writers, trial, count, count / elapsed,
                percentile(0.5), percentile(0.95), queries, queries.toDouble() / latency.size,
                waitPercent(0), waitPercent(1), waitPercent(2), published / elapsed, gcTime() - gcBefore)
        }
    }

    private fun template(payload: Int, partition: Int, count: Int): List<PublishRecord> {
        val value = ByteArray(payload).also { java.util.Random(42).nextBytes(it) }
        return List(count) { PublishRecord(value, ByteArray(16) { it.toByte() }, listOf(Header("kind", ByteArray(8))), partition) }
    }

    private fun lease(delegate: DataSource, connection: Connection, queries: AtomicLong): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection = proxy(connection) { method, args ->
            if (method.name == "close") {
                connection.rollback()
                connection.autoCommit = true // Return a clean lease after the reader's short transaction.
                null
            } else {
                val result = invoke(connection, method, args)
                if (method.name == "prepareStatement") {
                    val statement = result as PreparedStatement
                    proxy(statement) { operation, parameters ->
                        if (operation.name == "executeQuery") queries.incrementAndGet()
                        invoke(statement, operation, parameters)
                    }
                } else result
            }
        }
    }

    private inline fun <reified T> proxy(target: T, crossinline handler: (java.lang.reflect.Method, Array<out Any?>?) -> Any?): T {
        check(T::class.java.isInstance(target))
        return Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(method, args) } as T
    }

    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try {
        method.invoke(target, *(args ?: emptyArray()))
    } catch (failure: InvocationTargetException) {
        throw failure.cause!!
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

    private fun writePlan(observer: Connection, topic: Topic, directory: Path) {
        observer.prepareStatement("EXPLAIN (ANALYZE, BUFFERS, SETTINGS, FORMAT TEXT) " + readSql(topic.id)).use { statement ->
            statement.setInt(1, 0)
            statement.setLong(2, 100)
            statement.setInt(3, 256)
            statement.setInt(4, 0)
            statement.setLong(5, 8L * 1024 * 1024)
            statement.setBoolean(6, true)
            val plan = statement.executeQuery().use { rows -> buildString { while (rows.next()) appendLine(rows.getString(1)) } }
            Files.writeString(directory.resolve("bounded-read-plan.txt"), plan)
        }
    }

    private fun text(connection: Connection, sql: String): String = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> check(rows.next()); rows.getString(1) }
    }

    private fun gcTime(): Long = ManagementFactory.getGarbageCollectorMXBeans().sumOf { it.collectionTime.coerceAtLeast(0) }
}
