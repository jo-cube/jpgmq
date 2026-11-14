package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicIntegerArray
import javax.sql.DataSource

internal object PollingBenchmark {
    private val directory = Path.of("build/benchmarks/polling")
    private val b = DeliveryBenchmark

    fun run(args: List<String>) {
        require(args.size == 1 && args.single() in listOf("plans", "delivery")) { "Use polling <plans|delivery>." }
        Files.createDirectories(directory)
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource = database.source
                maximumPoolSize = 8; minimumIdle = 8; connectionTimeout = 3000
                validationTimeout = 1000; maxLifetime = 0; keepaliveTime = 0
            }).use { pool ->
                Jpgmq.initialize(pool)
                val head = lsn(pool)
                val results = if (args.single() == "plans") listOf(false, true).associate { compacted ->
                    val topic = transaction(pool) { Jpgmq.createTopic(it, TopicConfig("plans-$compacted", 2, compacted, retention = if (compacted) null else Duration.ofMillis(1), compactionLag = if (compacted) Duration.ofMillis(1) else Duration.ZERO, tombstoneRetention = if (compacted) Duration.ofMillis(1) else null)) }
                    compacted.toString() to plans(pool, topic)
                } else listOf(true, false).associate { legacy -> legacy.toString() to delivery(pool, legacy) }
                val report = mapOf("profile" to args.single(), "results" to results, "wal_bytes" to wal(pool, head),
                    "server" to b.scalar(pool, "SHOW server_version"), "pool" to 8,
                    "durability" to b.scalar(pool, "SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')"))
                check(wal(pool, head) < 256L * 1024 * 1024) { "Polling probe WAL budget exceeded." }
                check(pool.hikariPoolMXBean.activeConnections == 0)
                Files.writeString(directory.resolve("${args.single()}.json"), b.json(report) + "\n")
                println("POLLING " + b.json(report))
            }
        }
    }

    private fun plans(source: DataSource, topic: Topic): List<Map<String, Any?>> {
        var children = 0
        val samples = mutableListOf<Map<String, Any?>>()
        for (target in listOf(1, 16, 64, 256)) {
            while (children < target) {
                if (children > 0) rotate(source, topic, children.toLong())
                Publisher(source, topic).publish(List(16) { PublishRecord(ByteArray(256) { 1 }, byteArrayOf(it.toByte()), partition = it % 2) })
                children++
            }
            source.connection.use { it.createStatement().use { s -> s.execute("ANALYZE jpgmq.topic_${topic.id}") } }
            val offset = (children - 1L) * 8
            val first = transaction(source) { c -> PartitionReader(source, topic).use { it.validate(c, mapOf(0 to offset)).getValue(0) } }
            for (legacy in listOf(true, false)) {
                val query = if (legacy) unprunedReadSql(topic.id, topic.config.compacted) else readSql(topic.id, topic.config.compacted)
                source.connection.use { connection ->
                    val original = connection.createStatement().use { s -> s.executeQuery("SHOW plan_cache_mode").use { r -> r.next(); r.getString(1) } }
                    try {
                        for (mode in listOf("auto", "force_custom_plan", "force_generic_plan")) {
                            connection.createStatement().use { it.execute("SET plan_cache_mode=$mode") }
                            connection.prepareStatement(query).use { statement ->
                                bind(statement, topic, offset, first, legacy)
                                repeat(8) { consume(statement, offset) }
                                val timing = List(24) { val began = System.nanoTime(); consume(statement, offset); (System.nanoTime() - began) / 1e6 }
                                val named = prepared(connection, query)
                                check(named != null) { "Expected pgJDBC server preparation." }
                                val arguments = arguments(topic, offset, first, legacy)
                                connection.createStatement().use { s -> s.executeQuery("EXPLAIN(ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) EXECUTE \"$named\"($arguments)").use { r ->
                                    check(r.next()); Files.writeString(directory.resolve("plan-${topic.config.compacted}-$target-$legacy-$mode.json"), r.getString(1))
                                } }
                                samples.add(mapOf("children" to target, "legacy" to legacy, "mode" to mode, "first_window" to first, "jdbc_ms" to summary(timing)))
                            }
                        }
                    } finally { connection.createStatement().use { it.execute("SET plan_cache_mode=$original") } }
                }
                val readSource = if (legacy) UnprunedSource(source, topic) else source
                PartitionReader(readSource, topic).use { reader ->
                    repeat(4) { check(reader.read(0, offset, ReadLimits(8)).records.size == 8) }
                    val allocated = b.allocated()
                    val timing = List(16) {
                        val began = System.nanoTime(); check(reader.read(0, offset, ReadLimits(8)).records.size == 8)
                        (System.nanoTime() - began) / 1e6
                    }
                    samples.add(mapOf("children" to target, "legacy" to legacy, "reader_ms" to summary(timing), "jvm_allocated_bytes" to b.allocated() - allocated))
                }
            }
        }
        // Prepared handles survive both parent invalidations. No read transaction spans DDL.
        for (legacy in listOf(true, false)) source.connection.use { connection ->
            val query = if (legacy) unprunedReadSql(topic.id, topic.config.compacted) else readSql(topic.id, topic.config.compacted)
            val offset = 255L * 8
            connection.prepareStatement(query).use { statement ->
                bind(statement, topic, offset, 255, legacy); repeat(8) { consume(statement, offset) }
                transaction(source) { StorageWindows.provision(it, topic, 256) }
                val start = System.nanoTime(); consume(statement, offset); val attach = (System.nanoTime() - start) / 1e6
                // Fixture-only empty successor detach isolates invalidation without losing records.
                source.connection.use { c -> c.createStatement().use { it.execute("ALTER TABLE jpgmq.topic_${topic.id} DETACH PARTITION jpgmq.topic_${topic.id}_w256 CONCURRENTLY") } }
                val next = System.nanoTime(); consume(statement, offset); val detach = (System.nanoTime() - next) / 1e6
                source.connection.use { c -> c.createStatement().use {
                    it.execute("DROP TABLE jpgmq.topic_${topic.id}_w256")
                    it.execute("DELETE FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND window_id=256 AND state='prepared'")
                } }
                val warm = List(24) { val began = System.nanoTime(); consume(statement, offset); (System.nanoTime() - began) / 1e6 }
                samples.add(mapOf("ddl" to true, "legacy" to legacy, "attach_first_ms" to attach, "detach_first_ms" to detach, "warm_ms" to summary(warm)))
            }
        }
        return samples
    }

    private fun delivery(pool: HikariDataSource, legacy: Boolean): Map<String, Any?> {
        val topic = transaction(pool) { Jpgmq.createTopic(it, TopicConfig("delivery-$legacy", 2, retention = Duration.ofMillis(1))) }
        repeat(256) { window ->
            if (window > 0) rotate(pool, topic, window.toLong())
            Publisher(pool, topic).publish(List(16) { PublishRecord(ByteArray(256), partition = it % 2) })
        }
        pool.connection.use { it.createStatement().use { s -> s.execute("ANALYZE jpgmq.topic_${topic.id}") } }
        val counted = DeliveryBenchmark.CountedSource(pool)
        val readerSource = if (legacy) UnprunedSource(counted, topic) else counted
        val group = GroupConfig("delivery-$legacy")
        val result: Map<String, Any?>
        Consumer(readerSource, topic, group).use { first -> Consumer(readerSource, topic, group).use { second ->
            check(first.poll(wait = Duration.ZERO).records.isEmpty()); check(second.poll(wait = Duration.ZERO).records.isEmpty())
            val perWriter = 32768; val warmup = 1024
            val finished = AtomicBoolean()
            val acknowledged = AtomicInteger()
            val seen = AtomicIntegerArray(2 * (warmup + perWriter))
            val warmed = CountDownLatch(2 * warmup); val drained = CountDownLatch(2 * perWriter)
            val rotateAt = CountDownLatch(2); val publishing = AtomicBoolean()
            val peak = AtomicInteger()
            Executors.newFixedThreadPool(5).use { workers ->
                val consumers = listOf(first, second).map { consumer -> workers.submit {
                    while (!finished.get()) {
                        val batch = consumer.poll(maxRecords = 64, wait = Duration.ofMillis(10))
                        for (record in batch.records) {
                            val body = ByteBuffer.wrap(checkNotNull(record.value))
                            val phase = body.int; val partition = body.int; val sequence = body.int
                            check(partition == record.partition)
                            check(record.offset == 2048L + (if (phase == 0) 0 else warmup) + sequence)
                        }
                        consumer.commit(batch)
                        for (record in batch.records) {
                            val body = ByteBuffer.wrap(record.value!!)
                            val phase = body.int; val partition = body.int; val sequence = body.int
                            val index = partition * (warmup + perWriter) + (if (phase == 0) 0 else warmup) + sequence
                            check(seen.compareAndSet(index, 0, 1)) { "Duplicate acknowledged identity." }
                            if (phase == 0) warmed.countDown() else { acknowledged.incrementAndGet(); drained.countDown() }
                        }
                    }
                } }
                fun produce(phase: Int, count: Int) = List(2) { partition -> workers.submit {
                    val publisher = Publisher(counted, topic)
                    for (start in 0 until count step 256) {
                        val input = List(256) { n -> PublishRecord(ByteBuffer.allocate(256).putInt(phase).putInt(partition).putInt(start + n).array(), partition = partition) }
                        publisher.publish(input)
                        peak.accumulateAndGet(pool.hikariPoolMXBean.activeConnections, ::maxOf)
                        if (phase == 1 && start == 8192) rotateAt.countDown()
                    }
                } }
                try {
                    produce(0, warmup).forEach { it.get(15, TimeUnit.SECONDS) }
                    check(warmed.await(15, TimeUnit.SECONDS))
                    counted.clearTimings()
                    val statements = counted.statements.get(); val commits = counted.commits.get()
                    val head = lsn(pool); val allocated = b.allocated(); val gc = b.gcMillis()
                    val began = System.nanoTime(); publishing.set(true)
                    val maintenance = workers.submit<Map<String, Any?>> {
                        check(rotateAt.await(10, TimeUnit.SECONDS))
                        val overlapped = publishing.get(); val start = System.nanoTime()
                        rotate(pool, topic, 256)
                        check(Retention.reclaim(pool, topic))
                        mapOf("seconds" to (System.nanoTime() - start) / 1e9, "overlapped_publishing" to overlapped)
                    }
                    produce(1, perWriter).forEach { it.get(20, TimeUnit.SECONDS) }
                    val publishSeconds = (System.nanoTime() - began) / 1e9
                    val ackAtPublishEnd = acknowledged.get(); publishing.set(false)
                    check(drained.await(20, TimeUnit.SECONDS))
                    val seconds = (System.nanoTime() - began) / 1e9
                    val maintenanceResult = maintenance.get(15, TimeUnit.SECONDS)
                    result = mapOf("legacy" to legacy, "records" to 2 * perWriter, "warmup_records" to 2 * warmup,
                        "seconds_including_drain" to seconds, "acknowledged_per_second" to 2 * perWriter / seconds,
                        "publish_seconds" to publishSeconds, "acknowledged_at_publish_end" to ackAtPublishEnd,
                        "drain_seconds" to seconds - publishSeconds, "maintenance" to maintenanceResult,
                        "producer_batch" to 256, "consumer_poll" to 64, "producers" to 2, "members" to 2,
                        "peak_borrowed_sampled" to peak.get(), "statements" to counted.statements.get() - statements,
                        "commits" to counted.commits.get() - commits, "stages" to counted.timingSummary(),
                        "wal_bytes" to wal(pool, head), "jvm_allocated_bytes" to b.allocated() - allocated, "gc_ms" to b.gcMillis() - gc)
                    for (i in 0 until seen.length()) check(seen.get(i) == 1)
                    check(b.scalar(pool, "SELECT count(*) FROM jpgmq.group_assignments WHERE next_offset=${2048 + warmup + perWriter} AND group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='${group.name}')") == "2")
                } finally {
                    finished.set(true)
                    consumers.forEach { it.cancel(true) }
                }
            }
        } }
        return result
    }

    // Both paths retain the current validation/ownership statements, isolating the raw SQL change.
    private class UnprunedSource(private val delegate: DataSource, private val topic: Topic) : DataSource by delegate {
        private val current = readSql(topic.id, topic.config.compacted)
        private val previous = unprunedReadSql(topic.id, topic.config.compacted)
        override fun getConnection(): Connection {
            val raw = delegate.connection
            return object : Connection by raw {
                override fun prepareStatement(sql: String): PreparedStatement {
                    if (sql != current) return raw.prepareStatement(sql)
                    val statement = raw.prepareStatement(previous)
                    fun index(n: Int): Int? = if (topic.config.compacted) n.takeIf { it <= 6 } else when (n) { 3, 6 -> null; 4, 5 -> n - 1; 7, 8 -> n - 2; else -> n }
                    return object : PreparedStatement by statement {
                        override fun setInt(n: Int, value: Int) { index(n)?.let { statement.setInt(it, value) } }
                        override fun setLong(n: Int, value: Long) { index(n)?.let { statement.setLong(it, value) } }
                        override fun setBoolean(n: Int, value: Boolean) { index(n)?.let { statement.setBoolean(it, value) } }
                    }
                }
            }
        }
    }

    private fun bind(s: PreparedStatement, topic: Topic, offset: Long, first: Long, legacy: Boolean) {
        s.queryTimeout = 10
        s.setInt(1, 0); s.setLong(2, offset)
        if (legacy || topic.config.compacted) {
            s.setInt(3, 8); s.setInt(4, 0); s.setLong(5, 1048576); s.setBoolean(6, true)
            if (!legacy) s.setLong(7, first)
        } else {
            s.setLong(3, first); s.setInt(4, 8); s.setInt(5, 0); s.setLong(6, first); s.setLong(7, 1048576); s.setBoolean(8, true)
        }
    }
    private fun arguments(topic: Topic, offset: Long, first: Long, legacy: Boolean) = if (legacy) "0,$offset,8,0,1048576,true" else
        if (topic.config.compacted) "0,$offset,8,0,1048576,true,$first" else "0,$offset,$first,8,0,$first,1048576,true"
    private fun prepared(c: Connection, sql: String): String? {
        var index = 0
        val numbered = sql.replace(Regex("\\?")) { "${'$'}${++index}" }
        return c.prepareStatement("SELECT name FROM pg_prepared_statements WHERE statement=?").use { s ->
            s.setString(1, numbered); s.executeQuery().use { r -> if (r.next()) r.getString(1).also { check(it.matches(Regex("[A-Za-z0-9_]+"))) } else null }
        }
    }
    private fun consume(s: PreparedStatement, offset: Long) { s.executeQuery().use { r -> var n = 0; while (r.next()) { check(r.getLong(1) == offset + n); r.getBytes(3); n++ }; check(n == 8) } }
    private fun rotate(source: DataSource, topic: Topic, window: Long) { transaction(source) { StorageWindows.provision(it, topic, window) }; transaction(source) { StorageWindows.activate(it, topic, window) } }
    private fun lsn(source: DataSource) = b.scalar(source, "SELECT pg_current_wal_insert_lsn()::text")
    private fun wal(source: DataSource, start: String) = b.scalar(source, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$start'::pg_lsn)::bigint").toLong()
    private fun summary(values: List<Double>) = values.sorted().let { mapOf("p50" to it[it.size / 2], "p95" to it[(it.size * .95).toInt()], "max" to it.last()) }
    private fun <T> transaction(source: DataSource, action: (Connection) -> T): T = source.connection.use { c ->
        c.autoCommit = false
        try { action(c).also { c.commit() } } catch (error: Throwable) { runCatching { c.rollback() }; throw error }
    }
}
