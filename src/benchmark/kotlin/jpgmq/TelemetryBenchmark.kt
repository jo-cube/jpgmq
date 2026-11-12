package jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.samplers.Sampler
import kotlinx.coroutines.runBlocking
import java.lang.management.ManagementFactory
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.concurrent.ArrayBlockingQueue
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

// Small end-to-end comparison, including propagation storage cost, not a capacity test.
object TelemetryBenchmark {
    @JvmStatic fun main(args: Array<String>) = runBlocking<Unit> {
        require(args.isEmpty()) { "This experiment deliberately uses fixed bounded inputs." }
        BenchmarkDatabase().use { database ->
            val source = database.source
            Jpgmq.initialize(source)
            Pool(source).use { pool ->
                val lines = mutableListOf("trial,mode,operation,records,ms,records_per_sec,prepared_statements,commits,records_per_commit,wal_bytes,allocated_bytes")
                val input = List(512) { PublishRecord(ByteArray(256) { n -> (n * 31 + it).toByte() }, byteArrayOf(it.toByte()), partition = it % 4) }
                // One common warmup; recorded modes intentionally pay their SDK/propagation costs.
                val warm = topic(pool, "warm")
                repeat(8) { Publisher(pool, warm).publish(input.take(32)) }
                for (trial in 0..1) {
                    val modes = listOf("absent", "noop", "unsampled", "recording").let { if (trial == 0) it else it.reversed() }
                    for (mode in modes) {
                        GlobalOpenTelemetry.resetForTest()
                        val exporter = InMemorySpanExporter.create()
                        val reader = InMemoryMetricReader.create()
                        val sdk = OpenTelemetrySdk.builder()
                            .setTracerProvider(SdkTracerProvider.builder().setSampler(if (mode == "recording") Sampler.alwaysOn() else Sampler.alwaysOff())
                                .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build())
                            .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build()).build()
                        if (mode != "absent") GlobalOpenTelemetry.set(if (mode == "noop") OpenTelemetry.noop() else sdk)
                        try {
                            val topic = topic(pool, "case_${trial}_$mode")
                            fun measure(operation: String, records: Int, action: () -> Unit) {
                                val wal = scalar(pool, "SELECT pg_current_wal_insert_lsn()::text")
                                val statements = pool.statements.get(); val commits = pool.commits.get(); val allocation = allocated()
                                val start = System.nanoTime(); action(); val elapsed = (System.nanoTime() - start) / 1e6
                                val allocated = maxOf(0, allocated() - allocation)
                                val sql = pool.statements.get() - statements; val committed = pool.commits.get() - commits
                                val bytes = scalar(pool, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)")
                                val line = listOf(trial, mode, operation, records, elapsed, records * 1000 / elapsed, sql, committed,
                                    if (committed == 0) 0.0 else records.toDouble() / committed, bytes, allocated).joinToString(",")
                                lines.add(line); println(line)
                            }
                            val publisher = Publisher(pool, topic)
                            measure("sync", input.size) { input.chunked(32).forEach { publisher.publish(it) } }
                            val producer = AsyncPublisher(pool, topic, AsyncPublisherConfig(maxBatchRecords = 32))
                            try {
                                measure("async", input.size) { runBlocking {
                                    val receipts = input.map { producer.submit(it) }
                                    producer.shutdown(); receipts.forEach { it.await() }
                                } }
                            } finally { producer.close() }
                            Consumer(pool, topic, GroupConfig("group_${trial}_$mode", InitialOffset.EARLIEST)).use { consumer ->
                                measure("poll_commit", input.size * 2) {
                                    var read = 0
                                    while (read < input.size * 2) {
                                        val batch = consumer.poll(32, wait = Duration.ZERO)
                                        check(batch.records.isNotEmpty()); read += batch.records.size; consumer.commit(batch)
                                    }
                                    check(consumer.poll(wait = Duration.ZERO).records.isEmpty())
                                }
                            }
                            // Isolate one-topic idle planning; no timer waits or private scheduler hooks.
                            measure("idle_plan", 0) { pool.connection.use { connection -> repeat(32) {
                                Telemetry.measure("maintenance") { _ -> check(!maintenancePlan(connection, topic, it % 4).needed) }
                            } } }
                            check(pool.borrowed.get() == 0)
                            check(scalar(pool, "SELECT count(*) FROM jpgmq.topic_${topic.id}").toInt() == input.size * 2)
                        } finally { sdk.close(); GlobalOpenTelemetry.resetForTest() }
                    }
                }
                val output = Path.of("build/benchmarks/telemetry.csv")
                Files.createDirectories(output.parent); Files.write(output, lines)
                println("Peak producer/consumer connections: ${pool.peak.get()} of 2 pre-opened; all returned.")
            }
        }
    }

    private class Pool(source: DataSource) : DataSource by source, AutoCloseable {
        private val all = List(2) { source.connection }
        private val available = ArrayBlockingQueue(2, false, all)
        val borrowed = AtomicInteger(); val peak = AtomicInteger(); val statements = AtomicInteger(); val commits = AtomicInteger()
        override fun getConnection(): Connection {
            val raw = available.take()
            peak.accumulateAndGet(borrowed.incrementAndGet(), ::maxOf)
            return object : Connection by raw {
                private var closed = false
                override fun prepareStatement(sql: String): PreparedStatement { statements.incrementAndGet(); return raw.prepareStatement(sql) }
                override fun commit() { raw.commit(); commits.incrementAndGet() }
                override fun close() {
                    if (!closed) {
                        closed = true
                        try { raw.autoCommit = true } finally { borrowed.decrementAndGet(); available.add(raw) }
                    }
                }
            }
        }
        override fun close() { all.forEach(Connection::close) }
    }
    private fun topic(source: DataSource, name: String) = source.connection.use { connection ->
        connection.autoCommit = false
        try { Jpgmq.createTopic(connection, TopicConfig(name, 4)).also { connection.commit() } }
        catch (error: Throwable) { connection.rollback(); throw error }
    }
    private fun scalar(source: DataSource, sql: String): String = source.connection.use { connection ->
        connection.createStatement().use { it.executeQuery(sql).use { rows -> check(rows.next()); rows.getString(1) } }
    }
    private fun allocated(): Long {
        val bean = ManagementFactory.getThreadMXBean() as? com.sun.management.ThreadMXBean ?: return 0
        if (!bean.isThreadAllocatedMemorySupported || !bean.isThreadAllocatedMemoryEnabled) return 0
        return bean.getThreadAllocatedBytes(bean.allThreadIds).sumOf { maxOf(0, it) }
    }
}
