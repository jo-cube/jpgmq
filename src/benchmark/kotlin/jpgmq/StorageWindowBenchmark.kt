package jpgmq

import org.postgresql.ds.PGSimpleDataSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.util.Locale
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

object StorageWindowBenchmark {
    @JvmStatic
    fun main(args: Array<String>) {
        val seconds = args.getOrNull(0)?.toInt() ?: 2
        val trials = args.getOrNull(1)?.toInt() ?: 3
        val rotations = args.getOrNull(2)?.toInt() ?: 8
        require(seconds > 0 && trials > 0 && rotations in 1..100)
        val name = "jpgmq_bench_${UUID.randomUUID().toString().replace("-", "")}"
        val admin = source("postgres")
        admin.connection.use { execute(it, "CREATE DATABASE $name TEMPLATE template0") }
        try {
            val source = source(name)
            Jpgmq.initialize(source)
            val directory = Path.of("build/benchmarks/windows")
            Files.createDirectories(directory)
            source.connection.use { management ->
                println("JDK ${System.getProperty("java.version")}; " + query(management, "SELECT version()"))
                println(listOf("fsync", "synchronous_commit", "full_page_writes", "shared_buffers").joinToString { "$it=${query(management, "SHOW $it")}" })
                Files.newBufferedWriter(directory.resolve("lifecycle.csv")).use { lifecycle ->
                    Files.newBufferedWriter(directory.resolve("publishing.csv")).use { publishing ->
                        lifecycle.appendLine("partitions,trial,window,provision_ms,activation_ms")
                        publishing.appendLine("partitions,trial,windows,batch,writers,messages,msg_per_sec,p50_ms,p95_ms,wal_bytes_per_msg")
                        for (partitions in listOf(4, 256)) for (trial in 1..trials) {
                            val topic = transaction(management) { Jpgmq.createTopic(it, TopicConfig("case_${partitions}_$trial", partitions)) }
                            source.connection.use { physical ->
                                val publisher = Publisher(leaseSource(source, physical), topic)
                                val random = java.util.Random(42)
                                val value = ByteArray(256).also(random::nextBytes)
                                val key = ByteArray(16).also(random::nextBytes)
                                val records = List(256) { PublishRecord(value, key, partition = it % partitions) }
                                fun measure(windows: Int) {
                                    repeat(30) { publisher.publish(records) }
                                    val walBefore = query(management, "SELECT pg_current_wal_insert_lsn()::text")
                                    val times = ArrayList<Long>()
                                    val start = System.nanoTime()
                                    val end = start + TimeUnit.SECONDS.toNanos(seconds.toLong())
                                    do {
                                        val before = System.nanoTime()
                                        publisher.publish(records)
                                        times.add(System.nanoTime() - before)
                                    } while (System.nanoTime() < end)
                                    val elapsed = System.nanoTime() - start
                                    val messages = times.size.toLong() * records.size
                                    val wal = query(management, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(), '$walBefore'::pg_lsn)").toDouble()
                                    times.sort()
                                    fun percentile(p: Double) = times[((times.size - 1) * p).toInt()] / 1e6
                                    val row = String.format(Locale.ROOT, "%d,%d,%d,256,1,%d,%.0f,%.3f,%.3f,%.1f", partitions, trial, windows, messages,
                                        messages * 1e9 / elapsed, percentile(0.5), percentile(0.95), wal / messages)
                                    publishing.appendLine(row)
                                    publishing.flush()
                                    println("publish,$row")
                                }
                                measure(1)
                                for (window in 1..rotations) {
                                    val before = System.nanoTime()
                                    check(transaction(management) { StorageWindows.provision(it, topic, window.toLong()) })
                                    val provisioned = System.nanoTime()
                                    check(transaction(management) { StorageWindows.activate(it, topic, window.toLong()) })
                                    val activated = System.nanoTime()
                                    val row = String.format(Locale.ROOT, "%d,%d,%d,%.3f,%.3f", partitions, trial, window,
                                        (provisioned - before) / 1e6, (activated - provisioned) / 1e6)
                                    lifecycle.appendLine(row)
                                    println("rotate,$row")
                                }
                                lifecycle.flush()
                                measure(rotations + 1)
                                val count = query(management, "SELECT count(*) FROM jpgmq.topic_${topic.id}").toLong()
                                check(count == query(management, "SELECT sum(next_offset) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}").toLong())
                                check(query(management, "SELECT count(*) FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id}").toInt() == rotations * partitions)
                            }
                        }
                    }
                }
            }
        } finally {
            admin.connection.use { execute(it, "DROP DATABASE $name WITH (FORCE)") }
        }
    }

    private fun <T> transaction(connection: Connection, block: (Connection) -> T): T {
        connection.autoCommit = false
        try { return block(connection).also { connection.commit() } }
        catch (error: Throwable) {
            try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            throw error
        } finally { connection.autoCommit = true }
    }

    // One producer connection, leased repeatedly; the harness owns its physical lifetime.
    private fun leaseSource(delegate: DataSource, physical: Connection): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection = Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
            if (method.name == "close") null else try { method.invoke(physical, *(args ?: emptyArray())) }
            catch (error: InvocationTargetException) { throw error.cause!! }
        } as Connection
    }

    private fun source(database: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1"))
        setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt() ?: 55432))
        databaseName = database
        user = "postgres"
        password = "jpgmq-test"
        connectTimeout = 5
        socketTimeout = 30
    }

    private fun execute(connection: Connection, sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection, sql: String): String = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> check(rows.next()); rows.getString(1) }
    }
}
