package io.github.jocube.jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.samplers.Sampler
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.management.ManagementFactory
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.SQLException
import java.sql.Statement
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.Executors
import javax.sql.DataSource

class MixedWorkloadIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var base: BorrowedDataSource
    private lateinit var source: DataSource
    private lateinit var reader: InMemoryMetricReader
    private lateinit var sdk: OpenTelemetrySdk
    private val workers = mutableListOf<Maintenance>()
    private val consumers = mutableListOf<Consumer>()
    private val open = AtomicInteger(); private val peak = AtomicInteger()
    private val borrows = AtomicInteger(); private val borrowNanos = AtomicLong()
    private val reclaimedBytes = AtomicLong()

    @BeforeEach fun initialize() {
        database = TestDatabase(); base = database.dataSource()
        source = object : DataSource by base {
            override fun getConnection(): Connection {
                val start = System.nanoTime()
                val raw = base.connection
                borrowNanos.addAndGet(System.nanoTime() - start); borrows.incrementAndGet()
                peak.accumulateAndGet(open.incrementAndGet(), ::maxOf)
                return object : Connection by raw {
                    private val returned = AtomicBoolean()
                    override fun createStatement(): Statement {
                        val statement = raw.createStatement()
                        return object : Statement by statement {
                            override fun execute(sql: String): Boolean {
                                if (sql.startsWith("DROP TABLE IF EXISTS jpgmq.topic_")) {
                                    val relation = sql.removePrefix("DROP TABLE IF EXISTS ")
                                    raw.createStatement().use { observer -> observer.executeQuery("SELECT coalesce(pg_total_relation_size(to_regclass('$relation')),0)").use { rows ->
                                        rows.next(); reclaimedBytes.addAndGet(rows.getLong(1))
                                    } }
                                }
                                return statement.execute(sql)
                            }
                        }
                    }
                    override fun close() {
                        try { raw.close() } finally { if (returned.compareAndSet(false, true)) open.decrementAndGet() }
                    }
                }
            }
        }
        Jpgmq.initialize(source)
        GlobalOpenTelemetry.resetForTest(); reader = InMemoryMetricReader.create()
        sdk = OpenTelemetrySdk.builder().setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
            .setTracerProvider(SdkTracerProvider.builder().setSampler(Sampler.alwaysOff()).build()).build()
        GlobalOpenTelemetry.set(sdk)
    }

    @AfterEach fun cleanup() {
        try {
            workers.forEach(Maintenance::close)
            consumers.forEach { close(it) }
            assertEquals(0, open.get(), "Connections survived lifecycle cleanup")
        } finally { sdk.close(); GlobalOpenTelemetry.resetForTest(); database.close() }
    }

    @Test fun `mixed publishing rebalances bootstrap expiry and two maintainers preserve acknowledged state`() = runBlocking<Unit> {
        val log = topic("events", false, Duration.ofDays(1))
        val state = topic("state", true, Duration.ofMillis(1))
        val initialRelations = relationSizes()
        val payload = ByteArray(4096).also(java.util.Random(42)::nextBytes)
        fun stateRecord(round: Int, key: Int): PublishRecord {
            val deleted = round >= 3 && key % 8 == 0 && !(round == 7 && key == 0)
            val value = if (deleted) null else ByteBuffer.allocate(if (key % 8 == 1) 4100 else 260)
                .putInt(round).put(payload, 0, if (key % 8 == 1) 4096 else 256).array()
            return PublishRecord(value, "key-$key".toByteArray(), partition = key % 4)
        }
        Publisher(source, state).publish(List(64) { stateRecord(-1, it) })
        transaction { StorageWindows.provision(it, state, 1); StorageWindows.activate(it, state, 1) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${state.id} AND state='sealed'")
        while (Compaction.compact(source, state) != null) { }
        val abandoned = Consumer.bootstrap(source, state, GroupConfig("rebuild", InitialOffset.EARLIEST)).also(consumers::add)
        val unfinished = abandoned.poll(4, wait = Duration.ZERO)
        assertEquals(4, unfinished.records.size)
        val group = GroupConfig("live", InitialOffset.EARLIEST)
        val a = Consumer(source, log, group).also(consumers::add)
        val lagging = Consumer(source, log, GroupConfig("lagging", InitialOffset.EARLIEST)).also(consumers::add)
        assertTrue(a.poll(wait = Duration.ZERO).records.isEmpty())
        assertTrue(lagging.poll(wait = Duration.ZERO).records.isEmpty())
        val wal = scalar("SELECT pg_current_wal_insert_lsn()::text")
        val beforeAllocation = allocated(); val beforeGc = gcMillis(); val began = System.nanoTime()
        repeat(2) { workers.add(Maintenance(source, intervalMillis = 50)) }
        val phases = Channel<Int>()
        val sent = ConcurrentHashMap<Int, Long>()
        val published = ConcurrentHashMap<Int, PublishedRecord>()
        val publishingNanos = AtomicLong()
        val writer = async(Dispatchers.IO) {
            AsyncPublisher(source, log, AsyncPublisherConfig(maxBatchRecords = 16, maxBufferedRecords = 64)).use { producer ->
                val sync = Publisher(source, log); val keyed = Publisher(source, state)
                repeat(8) { round ->
                    val records = List(64) { slot ->
                        val id = round * 64 + slot; sent[id] = System.nanoTime()
                        PublishRecord(ByteBuffer.allocate(260).putInt(id).put(payload, 0, 256).array(), partition = id % 4)
                    }
                    val started = System.nanoTime()
                    val pending = records.drop(32).map { producer.submit(it) }
                    sync.publish(records.take(32)).forEachIndexed { index, result -> published[round * 64 + index] = result }
                    producer.flush()
                    pending.forEachIndexed { index, receipt -> published[round * 64 + 32 + index] = receipt.await() }
                    publishingNanos.addAndGet(System.nanoTime() - started)
                    keyed.publish(List(64) { stateRecord(round, it) })
                    phases.send(round)
                }
                producer.shutdown()
            }
        }
        val seen = HashMap<Int, PublishedRecord>(); val latencies = ArrayList<Long>(); var replays = 0
        var consumerNanos = 0L; var foregroundDeliveries = 0L; var maxHeap = 0L
        var maxLockWaiters = 0; var maxTransactionMillis = 0.0; var maxFrontierLag = 0L; var maxSealedWindows = 0L
        fun process(batch: ConsumerBatch) {
            batch.records.forEach { record ->
                val value = checkNotNull(record.value)
                val id = ByteBuffer.wrap(value).int
                assertArrayEquals(payload.copyOf(256), value.copyOfRange(4, value.size))
                val position = PublishedRecord(record.topicId, record.partition, record.offset)
                val prior = seen.put(id, position)
                if (prior == null) latencies.add(System.nanoTime() - sent.getValue(id)) else { assertEquals(prior, position); replays++ }
            }
        }
        var b: Consumer? = null
        var stale: ConsumerBatch? = null
        repeat(8) { round ->
            assertEquals(round, phases.receive())
            if (round == 0) {
                stale = lagging.poll(1, wait = Duration.ZERO)
                val revoked = a.poll(1024, wait = Duration.ZERO); process(revoked)
                b = Consumer(source, log, group).also(consumers::add)
                assertThrows(OwnershipLostException::class.java) { a.commit(revoked) }
            }
            val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
            while (scalar("SELECT sum(next_offset) FROM jpgmq.group_assignments a JOIN jpgmq.consumer_groups g ON g.id=a.group_id WHERE g.name='live'").toLong() < (round + 1) * 64L) {
                listOf(a, checkNotNull(b)).forEach { consumer ->
                    val start = System.nanoTime()
                    val batch = consumer.poll(128, wait = Duration.ZERO); process(batch); consumer.commit(batch)
                    consumerNanos += System.nanoTime() - start
                    foregroundDeliveries += batch.records.size
                }
                check(System.nanoTime() < deadline) { "Live consumers failed to advance" }
            }
            forceAge(log); forceAge(state)
            maxHeap = maxOf(maxHeap, ManagementFactory.getMemoryMXBean().heapMemoryUsage.used)
            maxFrontierLag = maxOf(maxFrontierLag, scalar("SELECT max(p.next_offset-f.next_offset) FROM jpgmq.partition_offsets p JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)").toLong())
            maxSealedWindows = maxOf(maxSealedWindows, scalar("SELECT count(*) FROM jpgmq.storage_windows WHERE state='sealed'").toLong())
            base.connection.use { connection -> connection.createStatement().use { observer ->
                observer.executeQuery("SELECT count(*) FILTER(WHERE wait_event_type='Lock'),coalesce(max(extract(epoch FROM(clock_timestamp()-xact_start))*1000),0) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user").use { rows ->
                    rows.next(); maxLockWaiters=maxOf(maxLockWaiters,rows.getInt(1)); maxTransactionMillis=maxOf(maxTransactionMillis,rows.getDouble(2))
                }
            } }
            if (round == 2) {
                // Expiration is a deterministic server-time fault, not a shortened production lifetime.
                database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()-interval '1 second' WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete")
                awaitSql("SELECT count(*) FROM jpgmq.group_assignments WHERE bootstrap_target IS NOT NULL AND bootstrap_valid_until IS NOT NULL", "0")
                assertThrows(BootstrapExpiredException::class.java) { abandoned.commit(unfinished) }
                close(abandoned)
            }
        }
        writer.await()
        listOf(a, checkNotNull(b)).forEach { consumer ->
            val batch = consumer.poll(1024, wait = Duration.ZERO); process(batch); consumer.commit(batch)
        }
        assertEquals(published.toMap(), seen)
        assertEquals(512, published.values.toSet().size)
        assertTrue(replays > 0, "Revoked uncommitted work should replay")
        forceAge(log); forceAge(state)
        awaitSql("SELECT sum(f.next_offset)=sum(p.next_offset) FROM jpgmq.compaction_frontiers f JOIN jpgmq.partition_offsets p USING(topic_id,partition_id) WHERE topic_id=${state.id}", "t")
        // Retention may reclaim without waiting for the deliberately lagging group.
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 days' WHERE topic_id=${log.id} AND state='sealed'")
        awaitSql("SELECT count(*) FROM jpgmq.storage_windows WHERE topic_id=${log.id} AND state IN ('sealed','reclaiming')", "0")
        assertThrows(RetentionGapException::class.java) { lagging.commit(checkNotNull(stale)) }
        close(lagging)
        awaitSql("SELECT count(*) FROM jpgmq.storage_windows WHERE topic_id=${state.id} AND state IN ('sealed','reclaiming')", "0")
        awaitSql("SELECT count(*) FROM jpgmq.compacted_${state.id} WHERE value IS NULL", "0")
        val rebuilt = HashMap<String, Int>() // Explicitly empty after the abandoned attempt.
        Consumer.bootstrap(source, state, GroupConfig("rebuild", InitialOffset.EARLIEST)).use { consumer ->
            do {
                val batch = consumer.poll(16, wait = Duration.ZERO)
                batch.records.forEach { record ->
                    val key = String(record.key!!)
                    if (record.value == null) rebuilt.remove(key) else {
                        assertArrayEquals(payload.copyOf(record.value.size - 4), record.value.copyOfRange(4, record.value.size))
                        rebuilt[key] = ByteBuffer.wrap(record.value).int
                    }
                }
                consumer.commit(batch)
            } while (consumer.bootstrapProgress().values.any { !it.complete })
        }
        assertEquals((0 until 64).filter { it % 8 != 0 || it == 0 }.associate { "key-$it" to 7 }, rebuilt)
        workers.forEach(Maintenance::close)
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
        source.connection.use { connection -> listOf(log, state).forEach { topic -> repeat(4) { partition ->
            assertFalse(maintenancePlan(connection, topic, partition).needed)
        } } }
        val elapsed = (System.nanoTime() - began) / 1e9
        val metrics = reader.collectAllMetrics()
        val occupancy = metrics.single { it.name == "jpgmq.producer.batch.records" }.histogramData.points
        val sorted = latencies.sorted()
        val report = listOf(
            "records=1088 (512 events, 512 state updates, 64 initial base records); partitions=4/topic; sync+async writers; two live members; two maintainers",
            "elapsed_seconds=$elapsed; acknowledged_event_records_per_second=${512 / elapsed}; first_delivery_p50_ms=${sorted[sorted.size / 2] / 1e6}; first_delivery_p95_ms=${sorted[(sorted.size * .95).toInt()] / 1e6}; replayed_deliveries=$replays",
            "async_batches=${occupancy.sumOf { it.count }}; async_average_records=${occupancy.sumOf { it.sum } / occupancy.sumOf { it.count }}; completed_maintenance_passes=${workers.sumOf { it.completedTasks }}",
            "event_publication_seconds=${publishingNanos.get() / 1e9}; event_publication_records_per_second=${512e9 / publishingNanos.get()}; observed_pending_topics_max=${metrics.single { it.name == "jpgmq.maintenance.pending_topics" }.histogramData.points.maxOf { it.max }}; final_pending_topics=0",
            "committed_consumer_records_per_second=${foregroundDeliveries * 1e9 / consumerNanos}; frontier_lag_max_offsets_per_partition=$maxFrontierLag; sealed_windows_max=$maxSealedWindows; final_frontier_lag=0",
            "peak_connections=${peak.get()}; borrows=${borrows.get()}; average_acquisition_ms_including_connect=${borrowNanos.get() / borrows.get() / 1e6}; allocated_bytes=${maxOf(0, allocated() - beforeAllocation)}; gc_ms=${gcMillis() - beforeGc}",
            "sampled_heap_peak_bytes=$maxHeap; sampled_lock_waiters_peak=$maxLockWaiters; sampled_transaction_max_ms=$maxTransactionMillis; foreground_poll_process_commit_ms=${consumerNanos / 1e6}; reclaimed_relation_bytes=${reclaimedBytes.get()}",
            "wal_bytes=${scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)::bigint")}",
            "windows=${scalar("SELECT string_agg(state||':'||n,',' ORDER BY state) FROM(SELECT state,count(*)n FROM jpgmq.storage_windows GROUP BY state)s")}; boundary_rows=${scalar("SELECT count(*) FROM jpgmq.window_partition_ends")}",
            "relation_bytes_before=$initialRelations; relation_bytes_after=${relationSizes()} (heap:index:toast+aux; baseline before initial base seed)",
            "table_stats=${scalar("SELECT sum(n_live_tup)||':'||sum(n_dead_tup)||':'||sum(autovacuum_count)||':'||sum(vacuum_count) FROM pg_stat_user_tables")} (live:dead:autovacuum:manualvacuum)",
        ).joinToString("\n", postfix = "\n")
        val output = Path.of("build/resilience/mixed.txt"); Files.createDirectories(output.parent); Files.writeString(output, report)
    }

    @Test fun `canceling rotation behind an active producer preserves the batch and another instance recovers`() {
        val topic = topic("cancelled", false, Duration.ofDays(1))
        Publisher(source, topic).publish(List(16) { PublishRecord(byteArrayOf(it.toByte()), partition = it % 4) })
        val consumer = Consumer(source, topic, GroupConfig("cancelled", InitialOffset.EARLIEST)).also(consumers::add)
        val initial = consumer.poll(wait = Duration.ZERO); consumer.commit(initial)
        val entered = CountDownLatch(1); val release = CountDownLatch(1)
        val held = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                return object : Connection by raw {
                    override fun commit() { entered.countDown(); check(release.await(10, TimeUnit.SECONDS)); raw.commit() }
                }
            }
        }
        Executors.newSingleThreadExecutor().use { executor ->
            val publishing = executor.submit<List<PublishedRecord>> { Publisher(held, topic).publish(List(32) { PublishRecord(byteArrayOf((it + 16).toByte()), partition = it % 4) }) }
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS))
                database.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='active'")
                val first = Maintenance(source, intervalMillis = 50).also(workers::add)
                awaitSql("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user AND wait_event_type='Lock' AND query LIKE '%SELECT active_window, current_setting%'", "1")
                first.close()
                assertEquals("0", scalar("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}"))
                assertEquals("prepared", scalar("SELECT state FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND window_id=1"))
                assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty())
                release.countDown(); assertEquals(32, publishing.get(5, TimeUnit.SECONDS).size)
                val second = Maintenance(source, intervalMillis = 50).also(workers::add)
                awaitSql("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}", "1")
                val batch = consumer.poll(wait = Duration.ZERO)
                assertEquals(32, batch.records.size); consumer.commit(batch)
                assertEquals("48", scalar("SELECT sum(next_offset) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}"))
                second.close()
            } finally { release.countDown() }
        }
    }

    @Test fun `role connection exhaustion fails accepted work explicitly and maintenance recovers after release`() = runBlocking<Unit> {
        val topic = topic("limited", false, Duration.ofDays(1))
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        database.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id}")
        database.executeAsAdmin("ALTER ROLE ${database.name} CONNECTION LIMIT 4")
        val held = List(4) { base.connection }
        val rejected = CountDownLatch(1)
        val exhausted = object : DataSource by source {
            override fun getConnection(): Connection = try { source.connection } catch (error: SQLException) {
                if (error.sqlState == "53300") rejected.countDown(); throw error
            }
        }
        val worker = Maintenance(exhausted, intervalMillis = 50).also(workers::add)
        try {
            assertTrue(rejected.await(5, TimeUnit.SECONDS))
            val producer = AsyncPublisher(exhausted, topic)
            try {
                val pending = producer.submit(PublishRecord(byteArrayOf(2), partition = 0))
                val error = assertThrows(PublicationException::class.java) { runBlocking { producer.flush(); pending.await() } }
                assertEquals(PublicationOutcome.NOT_COMMITTED, error.outcome)
                assertEquals("53300", error.sqlState)
            } finally { producer.abort() }
            assertThrows(SQLException::class.java) { Consumer(exhausted, topic, GroupConfig("limited")) }
        } finally { held.forEach(Connection::close) }
        awaitSql("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}", "1")
        AsyncPublisher(source, topic).use { producer ->
            val pending = producer.submit(PublishRecord(byteArrayOf(2), partition = 0)); producer.flush(); assertEquals(1L, pending.await().offset)
        }
        Consumer(source, topic, GroupConfig("limited", InitialOffset.EARLIEST)).use { consumer ->
            val batch = consumer.poll(wait = Duration.ZERO); assertEquals(listOf(0L, 1L), batch.records.map { it.offset }); consumer.commit(batch)
        }
        worker.close(); assertEquals("0", scalar("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
    }

    private fun topic(name: String, compacted: Boolean, retention: Duration) = transaction { Jpgmq.createTopic(it, TopicConfig(name, 4, compacted, retention = if (compacted) null else retention, compactionLag = if (compacted) retention else Duration.ZERO, tombstoneRetention = if (compacted) retention else null)) }
    private fun close(consumer: Consumer) { try { consumer.close() } catch (_: ConsumerFailedException) { } }
    private fun scalar(sql: String) = database.query(sql).single()
    private fun relationSizes() = scalar("SELECT sum(pg_relation_size(c.oid))||':'||sum(pg_indexes_size(c.oid))||':'||sum(pg_total_relation_size(c.oid)-pg_relation_size(c.oid)-pg_indexes_size(c.oid)) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='jpgmq' AND c.relkind='r'")
    private fun awaitSql(sql: String, expected: String) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
        base.connection.use { connection -> connection.createStatement().use { statement ->
            while (true) {
                val value = statement.executeQuery(sql).use { rows -> check(rows.next()); rows.getString(1) }
                if (value == expected) return
                check(System.nanoTime() < deadline) { "Expected $expected, got $value for $sql" }
                Thread.yield()
            }
        } }
    }
    private fun forceAge(topic: Topic) {
        val window = transaction { connection ->
            val active = connection.createStatement().use { it.executeQuery("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id} FOR SHARE").use { rows -> rows.next(); rows.getLong(1) } }
            val nonempty = connection.createStatement().use { it.executeQuery("SELECT EXISTS(SELECT 1 FROM jpgmq.topic_${topic.id} WHERE window_id=$active)").use { rows -> rows.next(); rows.getBoolean(1) } }
            connection.createStatement().use { it.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND window_id=$active") }
            if (nonempty) active else null
        }
        if (window != null) awaitSql("SELECT (active_window>$window)::text FROM jpgmq.topics WHERE id=${topic.id}", "true")
    }
    private fun <T> transaction(action: (Connection) -> T): T = source.connection.use {
        it.autoCommit = false
        try { action(it).also { _ -> it.commit() } } catch (error: Throwable) { it.rollback(); throw error }
    }
    private fun gcMillis() = ManagementFactory.getGarbageCollectorMXBeans().sumOf { maxOf(0, it.collectionTime) }
    private fun allocated(): Long {
        val bean = ManagementFactory.getThreadMXBean() as com.sun.management.ThreadMXBean
        return if (bean.isThreadAllocatedMemoryEnabled) bean.getThreadAllocatedBytes(bean.allThreadIds).sumOf { maxOf(0, it) } else 0
    }
}
