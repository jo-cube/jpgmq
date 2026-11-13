package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class ConsumerEfficiencyIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val consumers = mutableListOf<Consumer>()
    private val group = GroupConfig("idle", InitialOffset.EARLIEST, Duration.ofDays(1))

    @BeforeEach fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("events", 2, retention = Duration.ofMillis(1))) }
    }

    @AfterEach fun cleanup() {
        try { consumers.forEach { try { it.close() } catch (_: ConsumerFailedException) {} } }
        finally { database.close() }
    }

    @Test fun `verified idle polls use one read-only statement without acquiring transaction IDs`() {
        val queries = AtomicInteger()
        val c = consumer(observe { sql -> if (sql.contains("WITH requested")) queries.incrementAndGet() })
        assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty())
        val before = xid()
        repeat(16) { assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty()) }
        assertEquals(before, xid())
        assertEquals(16, queries.get())
        source.assertReleased()
    }

    @Test fun `read-only precheck falls back for new data and never changes durable positions`() {
        val c = consumer()
        c.poll(wait = Duration.ZERO)
        c.poll(wait = Duration.ZERO)
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        val batch = c.poll(wait = Duration.ZERO)
        assertEquals(listOf(0L), batch.records.map { it.offset })
        assertEquals(listOf("0", "0"), positions())
        c.commit(batch)
        assertEquals(listOf("1", "0"), positions())
    }

    @Test fun `idle members including one without assignments require no poll writes`() {
        val members = List(3) { consumer() }
        members.forEach { it.poll(wait = Duration.ZERO) }
        val before = xid()
        repeat(4) { members.forEach { assertTrue(it.poll(wait = Duration.ZERO).records.isEmpty()) } }
        assertEquals(before, xid())
    }

    @Test fun `continuous delivery does not add a precheck round trip`() {
        val prechecks = AtomicInteger()
        val c = consumer(observe { sql -> if (sql.contains("WITH requested")) prechecks.incrementAndGet() })
        Publisher(source, topic).publish(List(8) { PublishRecord(byteArrayOf(it.toByte()), partition = 0) })
        repeat(4) {
            val batch = c.poll(maxRecords = 2, wait = Duration.ZERO)
            assertEquals(2, batch.records.size)
            c.commit(batch)
        }
        assertEquals(0, prechecks.get())
    }

    @Test fun `publishing after an empty snapshot is delivered on the next poll`() = acrossEmptySnapshot {
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(7), partition = 0))
    }.let { c ->
        val batch = c.poll(wait = Duration.ZERO)
        assertEquals(listOf(0L), batch.records.map { it.offset })
        c.commit(batch)
    }

    @Test fun `expiry after an empty snapshot cannot authorize further polling`() = acrossEmptySnapshot {
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second'")
    }.let { c -> assertThrows(OwnershipLostException::class.java) { c.poll(wait = Duration.ZERO) }; Unit }

    @Test fun `reset after an empty snapshot cannot reuse the old owner or cursor`() {
        val old = acrossEmptySnapshot {
            Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
            database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second'")
            assertEquals(mapOf(0 to 1L), transaction { Jpgmq.resetOffsets(it, group.name, setOf(0), InitialOffset.LATEST) })
        }
        assertThrows(OwnershipLostException::class.java) { old.poll(wait = Duration.ZERO) }
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(2), partition = 0))
        val replacement = consumer()
        val batch = replacement.poll(wait = Duration.ZERO)
        assertEquals(listOf(1L), batch.records.map { it.offset })
        replacement.commit(batch)
    }

    @Test fun `compaction and source reclamation after an empty snapshot preserve the next delivery`() {
        val compacted = transaction { Jpgmq.createTopic(it, TopicConfig("state", 1, compacted = true)) }
        val c = acrossEmptySnapshot(compacted) {
            Publisher(source, compacted).publish(PublishRecord(byteArrayOf(7), byteArrayOf(1)))
            transaction { StorageWindows.provision(it, compacted, 1) }
            transaction { StorageWindows.activate(it, compacted, 1) }
            assertNotNull(Compaction.compact(source, compacted))
            assertTrue(Retention.reclaim(source, compacted))
        }
        val batch = c.poll(wait = Duration.ZERO)
        assertEquals(listOf(0L), batch.records.map { it.offset })
        assertArrayEquals(byteArrayOf(7), batch.records.single().value)
        c.commit(batch)
        assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty())
    }

    @Test fun `retention after an empty snapshot is reported even on another empty poll`() = acrossEmptySnapshot {
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(7), partition = 0))
        transaction { StorageWindows.provision(it, topic, 1) }
        transaction { StorageWindows.activate(it, topic, 1) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 day' WHERE state='sealed'")
        assertTrue(Retention.reclaim(source, topic))
    }.let { c -> assertThrows(RetentionGapException::class.java) { c.poll(wait = Duration.ZERO) }; Unit }

    @Test fun `deletion invalidity after an empty snapshot cannot be hidden by the idle path`() {
        val compacted = transaction {
            Jpgmq.createTopic(it, TopicConfig("state", 1, compacted = true, tombstoneRetention = Duration.ofMillis(1)))
        }
        val c = acrossEmptySnapshot(compacted) {
            Publisher(source, compacted).publish(PublishRecord(null, byteArrayOf(1)))
            transaction { StorageWindows.provision(it, compacted, 1) }
            transaction { StorageWindows.activate(it, compacted, 1) }
            assertNotNull(Compaction.compact(source, compacted))
            database.execute("UPDATE jpgmq.compacted_${compacted.id} SET appended_at=clock_timestamp()-interval '1 hour'")
            assertEquals(1, TombstoneExpiration.expire(source, compacted, 0))
        }
        assertThrows(DeletionHistoryGapException::class.java) { c.poll(wait = Duration.ZERO) }
    }

    @Test fun `assignment generation changes invalidate the idle hint`() {
        val c = consumer()
        c.poll(wait = Duration.ZERO)
        val second = consumer()
        Publisher(source, topic).publish(listOf(PublishRecord(byteArrayOf(1), partition = 0), PublishRecord(byteArrayOf(2), partition = 1)))
        val firstBatch = c.poll(wait = Duration.ZERO)
        val secondBatch = second.poll(wait = Duration.ZERO)
        assertEquals(setOf(0, 1), (firstBatch.records + secondBatch.records).map { it.partition }.toSet())
        assertEquals(1, firstBatch.records.size)
        assertEquals(1, secondBatch.records.size)
        c.commit(firstBatch)
        second.commit(secondBatch)
    }

    @Test fun `empty bootstrap completion still requires explicit fenced acknowledgement`() {
        val compacted = transaction { Jpgmq.createTopic(it, TopicConfig("state", 1, compacted = true)) }
        val c = Consumer.bootstrap(source, compacted, GroupConfig("bootstrap", lease = Duration.ofDays(1))).also(consumers::add)
        val batch = c.poll(wait = Duration.ZERO)
        assertEquals(setOf(0), batch.bootstrapCompletions)
        assertFalse(c.bootstrapProgress().getValue(0).complete)
        c.commit(batch)
        assertTrue(c.bootstrapProgress().getValue(0).complete)
        c.poll(wait = Duration.ZERO)
        val before = xid()
        c.poll(wait = Duration.ZERO)
        assertEquals(before, xid())
    }

    @Test fun `stalled processing terminates membership and stale batches cannot commit`() {
        val left = CountDownLatch(1)
        val ds = observe { sql -> if (sql.contains("DELETE FROM jpgmq.group_members")) left.countDown() }
        val c = Consumer(ds, topic, group, processingTimeout = Duration.ofMillis(300)).also(consumers::add)
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        val batch = c.poll(wait = Duration.ZERO)
        // Move only the monotonic test clock observation; no wall-clock lease sleeps.
        Consumer::class.java.getDeclaredField("processingStarted").apply { isAccessible = true }
            .set(c, System.nanoTime() - Duration.ofSeconds(1).toNanos())
        assertTrue(left.await(5, TimeUnit.SECONDS), "Maintenance did not release stalled ownership")
        assertInstanceOf(ProcessingTimeoutException::class.java, c.failure)
        assertThrows(ConsumerFailedException::class.java) { c.commit(batch) }
        val replacement = consumer()
        val replay = replacement.poll(wait = Duration.ZERO)
        assertEquals(0L, replay.records.single().offset)
        replacement.commit(replay)
    }

    @Test fun `healthy empty polls do not start the processing deadline`() {
        val c = Consumer(source, topic, group, processingTimeout = Duration.ofMillis(100)).also(consumers::add)
        repeat(64) { assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty()) }
        assertNull(c.failure)
    }

    @Test fun `deadline reached during a fenced commit rolls back its staged progress`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val block = AtomicBoolean(false)
        val c = consumer(observe { sql ->
            if (sql.contains("UPDATE jpgmq.group_assignments") && sql.contains("next_offset") && block.compareAndSet(true, false)) {
                entered.countDown()
                check(release.await(10, TimeUnit.SECONDS))
            }
        })
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        val batch = c.poll(wait = Duration.ZERO)
        val executor = Executors.newSingleThreadExecutor()
        try {
            block.set(true)
            val commit = executor.submit { assertThrows(ConsumerFailedException::class.java) { c.commit(batch) } }
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            Consumer::class.java.getDeclaredField("processingStarted").apply { isAccessible = true }
                .set(c, System.nanoTime() - Duration.ofMinutes(10).toNanos())
            release.countDown()
            commit.get(10, TimeUnit.SECONDS)
            assertEquals(listOf("0", "0"), positions())
        } finally { release.countDown(); executor.shutdownNow(); assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS)) }
    }

    @Test fun `configured deadlines permit long processing without changing membership policy`() {
        val c = Consumer(source, topic, group, processingTimeout = Duration.ofMinutes(30)).also(consumers::add)
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        val batch = c.poll(wait = Duration.ZERO)
        Consumer::class.java.getDeclaredField("processingStarted").apply { isAccessible = true }
            .set(c, System.nanoTime() - Duration.ofMinutes(10).toNanos())
        c.commit(batch)
        assertEquals(listOf("1", "0"), positions())
        assertNull(c.failure)
    }

    @Test fun `a paused committed response cannot retain ownership through continuing heartbeats`() {
        val one = transaction { Jpgmq.createTopic(it, TopicConfig("one", 1)) }
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val transferred = CountDownLatch(1)
        val block = AtomicBoolean(false)
        val paused = object : DataSource by source {
            override fun getConnection(): Connection {
                val connection = source.connection
                var progress = false
                return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
                    if (method.name == "prepareStatement") {
                        val sql = args!![0] as String
                        progress = progress || (sql.contains("UPDATE jpgmq.group_assignments") && sql.contains("next_offset"))
                    }
                    invoke(method, connection, args).also {
                        if (method.name == "commit" && progress && block.compareAndSet(true, false)) {
                            entered.countDown()
                            check(release.await(10, TimeUnit.SECONDS))
                        }
                    }
                } as Connection
            }
        }
        val config = GroupConfig("paused", InitialOffset.EARLIEST, Duration.ofMillis(300))
        val first = Consumer(paused, one, config, processingTimeout = Duration.ofSeconds(1)).also(consumers::add)
        Publisher(source, one).publish(PublishRecord(byteArrayOf(1)))
        val batch = first.poll(wait = Duration.ZERO)
        val executor = Executors.newSingleThreadExecutor()
        try {
            block.set(true)
            val commit = executor.submit { first.commit(batch) }
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            assertEquals(listOf("1"), database.query("SELECT next_offset::text FROM jpgmq.group_assignments WHERE topic_id=${one.id}"))
            // The server has committed; pause only the client response/foreground lock.
            database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()+interval '1 second' WHERE member_id='${first.memberId}'")
            Consumer::class.java.getDeclaredField("processingStarted").apply { isAccessible = true }
                .set(first, System.nanoTime() - Duration.ofMinutes(1).toNanos())
            val replacement = Consumer(observe { sql ->
                if (sql.contains("UPDATE jpgmq.group_assignments")) transferred.countDown()
            }, one, config).also(consumers::add)
            assertTrue(transferred.await(5, TimeUnit.SECONDS), "Overdue foreground call kept renewing its lease")
            // Wait behind the reconciling transaction's group fence, not an arbitrary sleep.
            transaction { c ->
                val owned = ConsumerGroups.lockAssignments(c, GroupMember(
                    database.query("SELECT id FROM jpgmq.consumer_groups WHERE name='paused'").single().toLong(), replacement.memberId,
                ))
                assertEquals(setOf(0), owned!!.keys)
            }
            release.countDown()
            commit.get(5, TimeUnit.SECONDS) // A delayed successful COMMIT is still successful.
            assertTrue(replacement.poll(wait = Duration.ZERO).records.isEmpty())
        } finally { release.countDown(); executor.shutdownNow(); assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS)) }
    }

    private fun acrossEmptySnapshot(atTopic: Topic = topic, change: () -> Unit): Consumer {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val block = AtomicBoolean(false)
        val c = Consumer(observe { sql ->
            if (sql.contains("WITH requested") && block.compareAndSet(true, false)) {
                entered.countDown()
                check(release.await(10, TimeUnit.SECONDS))
            }
        }, atTopic, group).also(consumers::add)
        c.poll(wait = Duration.ZERO)
        val executor = Executors.newSingleThreadExecutor()
        try {
            block.set(true)
            val poll = executor.submit<ConsumerBatch> { c.poll(wait = Duration.ZERO) }
            assertTrue(entered.await(5, TimeUnit.SECONDS))
            change()
            release.countDown()
            assertTrue(poll.get(10, TimeUnit.SECONDS).records.isEmpty())
            return c
        } finally { release.countDown(); executor.shutdownNow(); assertTrue(executor.awaitTermination(10, TimeUnit.SECONDS)) }
    }

    private fun consumer(ds: DataSource = source) = Consumer(ds, topic, group).also(consumers::add)
    private fun xid() = database.query("SELECT pg_snapshot_xmax(pg_current_snapshot())").single().toLong()
    private fun positions() = database.query("SELECT next_offset::text FROM jpgmq.group_assignments ORDER BY partition_id")
    private fun <T> transaction(action: (Connection) -> T): T = source.connection.use { c ->
        c.autoCommit = false
        action(c).also { c.commit() }
    }

    private fun observe(afterQuery: (String) -> Unit): DataSource = object : DataSource by source {
        override fun getConnection(): Connection {
            val connection = source.connection
            return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
                val result = invoke(method, connection, args)
                if (method.name == "prepareStatement") {
                    val sql = args!![0] as String
                    Proxy.newProxyInstance(PreparedStatement::class.java.classLoader, arrayOf(PreparedStatement::class.java)) { _, call, parameters ->
                        invoke(call, result, parameters).also { if (call.name.startsWith("execute")) afterQuery(sql) }
                    }
                } else result
            } as Connection
        }
    }

    private fun invoke(method: java.lang.reflect.Method, receiver: Any?, args: Array<out Any?>?): Any? =
        try { method.invoke(receiver, *(args ?: emptyArray())) }
        catch (error: InvocationTargetException) { throw error.cause ?: error }
}
