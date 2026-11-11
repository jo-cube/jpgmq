package jpgmq

import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.Statement
import java.time.Duration
import java.util.Locale
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import org.postgresql.ds.PGSimpleDataSource

object RetentionBenchmark {
    @JvmStatic
    fun main(args: Array<String>) {
        val seconds = args.getOrNull(0)?.toInt() ?: 2
        val trials = args.getOrNull(1)?.toInt() ?: 3
        require(seconds > 0 && trials > 0)
        val name = "jpgmq_bench_${UUID.randomUUID().toString().replace("-", "")}"
        val admin = source("postgres")
        admin.connection.use { sql(it, "CREATE DATABASE $name TEMPLATE template0") }
        try {
            val ds = source(name)
            Jpgmq.initialize(ds)
            val directory = Path.of("build/benchmarks/retention")
            Files.createDirectories(directory)
            Files.newBufferedWriter(directory.resolve("costs.csv")).use { csv ->
                csv.appendLine("partitions,trial,operation,records,records_per_sec,p50_ms,p95_ms,statements,freed_bytes")
                fun row(p: Int, t: Int, label: String, count: Long, elapsed: Long, times: List<Long>, calls: Int, freed: Long = 0) {
                    val sorted = times.sorted()
                    fun percentile(fraction: Double) = sorted[((sorted.size - 1) * fraction).toInt()] / 1e6
                    val line = String.format(Locale.ROOT, "%d,%d,%s,%d,%.0f,%.3f,%.3f,%d,%d", p, t, label, count,
                        count * 1e9 / elapsed, percentile(0.5), percentile(0.95), calls, freed)
                    csv.appendLine(line)
                    csv.flush()
                    println(line)
                }
                for (p in listOf(4, 256)) for (trial in 1..trials) {
                    val topic = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("retention_${p}_$trial", p, retention = Duration.ofHours(1))) }
                    val random = java.util.Random(42)
                    val value = ByteArray(256).also(random::nextBytes)
                    val key = ByteArray(16).also(random::nextBytes)
                    val template = List(256) { PublishRecord(value, key, partition = it % p) }
                    val perWindow = maxOf(4096, p * 128)
                    ds.connection.use { physical ->
                        val leased = lease(ds, physical)
                        val publisher = Publisher(leased, topic)
                        repeat(4) { window ->
                            repeat(perWindow / template.size) { publisher.publish(template) }
                            if (window < 3) {
                                transaction(ds) { StorageWindows.provision(it, topic, window + 1L) }
                                transaction(ds) { StorageWindows.activate(it, topic, window + 1L) }
                            }
                        }
                        fun publishing(label: String) {
                            repeat(20) { publisher.publish(template) }
                            val times = ArrayList<Long>()
                            val start = System.nanoTime()
                            do {
                                val before = System.nanoTime()
                                publisher.publish(template)
                                times.add(System.nanoTime() - before)
                            } while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds.toLong()))
                            row(p, trial, label, times.size.toLong() * 256, System.nanoTime() - start, times, 0)
                        }
                        fun reading(label: String, floor: Long, checked: Boolean) {
                            PartitionReader(ds, topic).use { reader ->
                                val positions = LongArray(p) { floor }
                                val limits = ReadLimits(256)
                                var partition = 0
                                var count = 0L
                                val times = ArrayList<Long>()
                                fun read(): Int {
                                    physical.autoCommit = false
                                    val batch = if (checked) reader.read(physical, partition, positions[partition], limits)
                                        else reader.readLocked(physical, partition, positions[partition], limits, true)
                                    physical.commit()
                                    positions[partition] = if (batch.records.isEmpty()) floor else batch.nextOffset
                                    partition = (partition + 1) % p
                                    return batch.records.size
                                }
                                repeat(20) { read() }
                                val start = System.nanoTime()
                                do {
                                    val before = System.nanoTime()
                                    count += read()
                                    times.add(System.nanoTime() - before)
                                } while (System.nanoTime() - start < TimeUnit.SECONDS.toNanos(seconds.toLong()))
                                row(p, trial, label, count, System.nanoTime() - start, times, times.size * if (checked) 2 else 1)
                                physical.autoCommit = true
                            }
                        }
                        publishing("publish_before")
                        reading("read_unchecked_diagnostic", 0, false)
                        reading("read_validated_before", 0, true)
                        val checks = ArrayList<Long>()
                        repeat(20) {
                            val before = System.nanoTime()
                            check(!Retention.reclaim(ds, topic))
                            checks.add(System.nanoTime() - before)
                        }
                        row(p, trial, "ineligible", 0, checks.sum(), checks, 40)
                        ds.connection.use { sql(it, "UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='sealed'") }
                        repeat(3) { window ->
                            var calls = 0
                            val ddlTimes = mutableMapOf<String, Long>()
                            val measured = measured(ds) { statement, nanos ->
                                calls++
                                if (statement.startsWith("ALTER TABLE")) ddlTimes["detach"] = nanos
                                if (statement.startsWith("DROP TABLE")) ddlTimes["drop"] = nanos
                            }
                            val before = System.nanoTime()
                            check(transaction(measured) { Retention.publishFloor(it, topic) } == window.toLong())
                            val elapsed = System.nanoTime() - before
                            row(p, trial, "floor_$window", 0, elapsed, listOf(elapsed), calls)
                            val size = ds.connection.use { query(it, "SELECT pg_total_relation_size('jpgmq.topic_${topic.id}_w$window')").toLong() }
                            calls = 0
                            val cleanupStart = System.nanoTime()
                            check(Retention.reclaim(measured, topic))
                            val cleanup = System.nanoTime() - cleanupStart
                            row(p, trial, "cleanup_$window", 0, cleanup, listOf(cleanup), calls, size)
                            for ((label, time) in ddlTimes) row(p, trial, "${label}_$window", 0, time, listOf(time), 1)
                        }
                        check(!Retention.reclaim(ds, topic))
                        val floor = 3L * perWindow / p
                        reading("read_validated_after", floor, true)
                        publishing("publish_after")
                        ds.connection.use { connection ->
                            check(query(connection, "SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass") == "1")
                            check(query(connection, "SELECT min(next_offset) FROM jpgmq.replay_floors WHERE topic_id=${topic.id}").toLong() == floor)
                            if (trial == 1 && p == 256) {
                                val plan = connection.createStatement().use { statement -> statement.executeQuery("EXPLAIN (ANALYZE, BUFFERS) SELECT partition_id,next_offset FROM jpgmq.replay_floors WHERE topic_id=${topic.id} AND partition_id=42 ORDER BY partition_id FOR SHARE").use { rows -> buildString { while (rows.next()) appendLine(rows.getString(1)) } } }
                                Files.writeString(directory.resolve("floor-plan.txt"), plan)
                            }
                        }
                    }
                }
            }
        } finally { admin.connection.use { sql(it, "DROP DATABASE $name WITH (FORCE)") } }
    }

    private fun measured(ds: DataSource, record: (String, Long) -> Unit): DataSource = object : DataSource by ds {
        override fun getConnection(): Connection = proxy(ds.connection) { connection, method, args ->
            val result = invoke(connection, method, args)
            if (result is Statement) {
                val type = if (result is PreparedStatement) PreparedStatement::class.java else Statement::class.java
                Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { _, operation, parameters ->
                    if (operation.name in listOf("execute", "executeQuery", "executeUpdate")) {
                        val start = System.nanoTime()
                        invoke(result, operation, parameters).also { record((args?.firstOrNull() ?: parameters?.firstOrNull()).toString().trim(), System.nanoTime() - start) }
                    } else invoke(result, operation, parameters)
                }
            } else result
        }
    }
    private fun lease(ds: DataSource, physical: Connection): DataSource = object : DataSource by ds {
        override fun getConnection(): Connection = proxy(physical) { connection, method, args ->
            if (method.name == "close") { connection.rollback(); connection.autoCommit = true; null }
            else invoke(connection, method, args)
        }
    }
    private inline fun <reified T> proxy(target: T, crossinline handler: (T, java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(target, method, args) } as T
    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try { method.invoke(target, *(args ?: emptyArray())) }
        catch (error: InvocationTargetException) { throw error.cause!! }
    private fun <T> transaction(ds: DataSource, action: (Connection) -> T): T = ds.connection.use { connection ->
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } }
        catch (error: Throwable) { try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }; throw error }
    }
    private fun sql(connection: Connection, sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection, sql: String) = connection.createStatement().use { statement -> statement.executeQuery(sql).use { rows -> check(rows.next()); rows.getString(1) } }
    private fun source(database: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1")); setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt() ?: 55432))
        databaseName = database; user = "postgres"; password = "jpgmq-test"; connectTimeout = 5; socketTimeout = 30
        applicationName = "jpgmq-retention-benchmark"
    }
}
