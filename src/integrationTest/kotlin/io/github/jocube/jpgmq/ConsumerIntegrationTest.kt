package io.github.jocube.jpgmq

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CancellationException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource

class ConsumerIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val consumers = mutableListOf<Consumer>()
    private val earliest = GroupConfig("workers", InitialOffset.EARLIEST)

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("events", 3)) }
    }

    @AfterEach
    fun cleanup() {
        try {
            consumers.forEach { consumer ->
                try { consumer.close() } catch (error: ConsumerFailedException) {
                    assertNotNull(consumer.failure, error.toString())
                }
            }
        } finally {
            if (::database.isInitialized) database.close()
        }
    }

    @Test
    fun `earliest consumption preserves binary records and commits exclusive boundaries`() {
        val headers = listOf(Header("x\u0000", byteArrayOf(0, -1)), Header("x\u0000", byteArrayOf()))
        Publisher(source, topic).publish(listOf(
            PublishRecord(byteArrayOf(-1, 0, 127), byteArrayOf(0, -128), headers, 0),
            PublishRecord(null, byteArrayOf(), partition = 1),
            PublishRecord(byteArrayOf(), partition = 2),
        ))
        val c = consumer()
        val batch = c.poll(wait = Duration.ZERO)
        assertEquals(3, batch.records.size)
        assertEquals(setOf(0, 1, 2), batch.records.map { it.partition }.toSet())
        assertEquals(mapOf(0 to 1L, 1 to 1L, 2 to 1L), batch.nextOffsets)
        val record = batch.records.first { it.partition == 0 }
        assertEquals(topic.id, record.topicId)
        assertEquals(0L, record.offset)
        assertArrayEquals(byteArrayOf(0, -128), record.key)
        assertArrayEquals(byteArrayOf(-1, 0, 127), record.value)
        assertEquals(headers, record.headers)
        assertTrue(record.appendedAt.isAfter(java.time.Instant.EPOCH))
        assertNull(batch.records.first { it.partition == 1 }.value)
        source.assertReleased()
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), progress())
        c.commit(batch)
        assertEquals(batch.nextOffsets, progress())
        assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty())
        c.commit(batch)
    }

    @Test
    fun `latest initializes on the first poll and then receives subsequent publications`() {
        publish(0, 2)
        val c = consumer(config = GroupConfig("latest"))
        publish(1, 1)
        assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty())
        assertEquals(mapOf(0 to 2L, 1 to 1L, 2 to 0L), progress("latest"))
        publish(0, 1)
        val batch = c.poll(wait = Duration.ZERO)
        assertEquals(2L, batch.records.single().offset)
        assertEquals(mapOf(0 to 3L), batch.nextOffsets)
        c.commit(batch)
        assertEquals(3L, progress("latest").getValue(0))
    }

    @Test
    fun `one outstanding batch prevents skipping records and older repeated commits do not regress progress`() {
        publish(0, 3)
        val c = consumer()
        val first = c.poll(maxRecords = 1, wait = Duration.ZERO)
        assertThrows(IllegalStateException::class.java) { c.poll(wait = Duration.ZERO) }
        assertEquals(0L, progress().getValue(0))
        c.commit(first)
        val second = c.poll(maxRecords = 1, wait = Duration.ZERO)
        assertEquals(1L, second.records.single().offset)
        c.commit(second)
        c.commit(first)
        assertEquals(2L, progress().getValue(0))
        val third = c.poll(maxRecords = 1, wait = Duration.ZERO)
        c.commit(first) // Repeating an older commit must not acknowledge this outstanding delivery.
        assertThrows(IllegalStateException::class.java) { c.poll(wait = Duration.ZERO) }
        c.commit(third)
        assertEquals(3L, progress().getValue(0))
    }

    @Test
    fun `uncommitted delivery replays after close and restart`() {
        publish(0, 2)
        val first = consumer()
        val uncommitted = first.poll(maxRecords = 1, wait = Duration.ZERO)
        first.close()
        val second = consumer()
        assertNotEquals(first.memberId, second.memberId)
        val replay = second.poll(maxRecords = 1, wait = Duration.ZERO)
        assertEquals(uncommitted.records.single().offset, replay.records.single().offset)
        second.commit(replay)
        assertEquals(1L, second.poll(maxRecords = 1, wait = Duration.ZERO).records.single().offset)
    }

    @Test
    fun `application processing exception does not automatically commit`() {
        publish(0, 1)
        assertThrows(IllegalArgumentException::class.java) {
            consumer().use { c ->
                assertEquals(0L, c.poll(wait = Duration.ZERO).records.single().offset)
                throw IllegalArgumentException("processing failed")
            }
        }
        assertEquals(0L, progress().getValue(0))
        val next = consumer()
        val replay = next.poll(wait = Duration.ZERO)
        assertEquals(0L, replay.records.single().offset)
        next.commit(replay)
    }

    @Test
    fun `foreign batches and mutable delivery collections cannot manufacture commit boundaries`() {
        publish(0, 2)
        val a = consumer()
        val b = consumer(config = earliest.copy(name = "other"))
        val batch = a.poll(maxRecords = 1, wait = Duration.ZERO)
        assertThrows(IllegalArgumentException::class.java) { b.commit(batch) }
        assertThrows(UnsupportedOperationException::class.java) { (batch.records as MutableList).clear() }
        assertThrows(UnsupportedOperationException::class.java) { (batch.nextOffsets as MutableMap)[0] = 100L }
        batch.records.single().value!![0] = 42
        assertEquals(mapOf(0 to 1L), batch.nextOffsets)
        a.commit(batch)
        assertEquals(1L, progress().getValue(0))
        assertTrue(progress("other").isEmpty())
    }

    @Test
    fun `bounded counts bytes oversized records and fairness reuse sequential poll semantics`() {
        Publisher(source, topic).publish(List(4) { PublishRecord(ByteArray(10), partition = 0) } +
            listOf(PublishRecord(ByteArray(1000), partition = 1), PublishRecord(ByteArray(5), partition = 2)))
        val c = consumer()
        val a = c.poll(maxRecords = 1, maxBytes = 15, wait = Duration.ZERO)
        assertEquals(0, a.records.single().partition)
        c.commit(a)
        val b = c.poll(maxRecords = 1, maxBytes = 15, wait = Duration.ZERO)
        assertEquals(1, b.records.single().partition)
        assertEquals(1000, b.records.single().value!!.size)
        c.commit(b)
        val d = c.poll(maxRecords = 1, maxBytes = 15, wait = Duration.ZERO)
        assertEquals(2, d.records.single().partition)
        c.commit(d)
        assertThrows(IllegalArgumentException::class.java) { c.poll(maxRecords = 0) }
        assertThrows(IllegalArgumentException::class.java) { c.poll(maxBytes = 0) }
        assertThrows(IllegalArgumentException::class.java) { c.poll(wait = Duration.ofMillis(-1)) }
    }

    @Test
    fun `empty polls do not advance progress and sparse offsets advance by record offset`() {
        val c = consumer()
        val empty = c.poll(wait = Duration.ZERO)
        assertTrue(empty.records.isEmpty())
        assertTrue(empty.nextOffsets.isEmpty())
        c.commit(empty)
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), progress())
        publish(0, 6)
        database.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE record_offset IN (0,1,3,4)")
        val first = c.poll(maxRecords = 1, wait = Duration.ZERO)
        assertEquals(2L, first.records.single().offset)
        assertEquals(mapOf(0 to 3L), first.nextOffsets)
        c.commit(first)
        val next = c.poll(wait = Duration.ZERO)
        assertEquals(5L, next.records.single().offset)
        assertEquals(mapOf(0 to 6L), next.nextOffsets)
        c.commit(next)
    }

    @Test
    fun `multiple consumers obtain disjoint balanced assignments and leave promptly hands partitions back`() {
        (0..2).forEach { publish(it, 1) }
        val a = consumer()
        val b = consumer()
        assertEquals(listOf(1, 2), ownership().values.groupingBy { it }.eachCount().values.sorted())
        val ba = a.poll(wait = Duration.ZERO)
        val bb = b.poll(wait = Duration.ZERO)
        assertEquals(3, ba.records.size + bb.records.size)
        assertTrue(ba.nextOffsets.keys.intersect(bb.nextOffsets.keys).isEmpty())
        a.commit(ba)
        b.commit(bb)
        b.close()
        assertEquals(setOf(a.memberId.toString()), ownership().values.toSet())
        assertTrue(a.poll(wait = Duration.ZERO).records.isEmpty())
        assertEquals(0, database.query("SELECT count(*) FROM jpgmq.group_members WHERE member_id='${b.memberId}'").single().toInt())
    }

    @Test
    fun `stale multi-partition batch fails atomically and unchanged partitions replay after rebalance`() {
        (0..2).forEach { publish(it, 1) }
        val a = consumer()
        val old = a.poll(wait = Duration.ZERO)
        val b = consumer()
        assertThrows(OwnershipLostException::class.java) { a.commit(old) }
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), progress())
        val replayA = a.poll(wait = Duration.ZERO)
        val replayB = b.poll(wait = Duration.ZERO)
        assertEquals(3, replayA.records.size + replayB.records.size)
        assertTrue((replayA.records + replayB.records).all { it.offset == 0L })
        a.commit(replayA)
        b.commit(replayB)
        assertEquals(mapOf(0 to 1L, 1 to 1L, 2 to 1L), progress())
    }

    @Test
    fun `batch touching unchanged ownership can commit despite changes to other partitions`() {
        (0..2).forEach { publish(it, 1) }
        val a = consumer()
        val batch = a.poll(maxRecords = 1, wait = Duration.ZERO)
        val b = consumer()
        assertEquals(a.memberId.toString(), ownership().getValue(batch.records.single().partition))
        a.commit(batch)
        val nextA = a.poll(wait = Duration.ZERO)
        val nextB = b.poll(wait = Duration.ZERO)
        assertEquals(2, nextA.records.size + nextB.records.size)
    }

    @Test
    fun `poll read transaction fences reassignment until its reads complete`() {
        (0..2).forEach { publish(it, 1) }
        val a = consumer(ds = named(source, "poll-owner"))
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK TABLE jpgmq.topic_${topic.id} IN ACCESS EXCLUSIVE MODE") }
            Executors.newFixedThreadPool(2).use { workers ->
                val polling = workers.submit<ConsumerBatch> { a.poll(wait = Duration.ZERO) }
                try {
                    awaitBlocked("poll-owner", pid(gate))
                    val ownerPid = database.query("SELECT pid FROM pg_stat_activity WHERE application_name='poll-owner' AND datname=current_database()").single().toInt()
                    val joining = workers.submit<Consumer> { Consumer(named(source, "joining-owner"), topic, earliest) }
                    awaitBlocked("joining-owner", ownerPid)
                    assertFalse(joining.isDone)
                    gate.commit()
                    val batch = polling.get(10, TimeUnit.SECONDS)
                    val b = joining.get(10, TimeUnit.SECONDS).also(consumers::add)
                    assertEquals(3, batch.records.size)
                    assertThrows(OwnershipLostException::class.java) { a.commit(batch) }
                    assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), progress())
                    assertEquals(1, b.poll(wait = Duration.ZERO).records.size)
                } finally { gate.rollback() }
            }
        }
    }

    @Test
    fun `heartbeats continue past the original lease while application holds an uncommitted batch`() {
        publish(0, 1)
        val config = earliest.copy(lease = Duration.ofMillis(900))
        val c = consumer(config = config)
        val batch = c.poll(wait = Duration.ZERO)
        val initial = database.query("SELECT lease_until::text FROM jpgmq.group_members WHERE member_id='${c.memberId}'").single()
        awaitCondition("Heartbeat did not keep membership alive beyond its original deadline") {
            database.query("SELECT (clock_timestamp() > '$initial'::timestamptz AND lease_until > clock_timestamp())::text FROM jpgmq.group_members WHERE member_id='${c.memberId}'").singleOrNull() == "true"
        }
        assertEquals(0L, progress().getValue(0))
        c.commit(batch)
        assertEquals(1L, progress().getValue(0))
        assertNull(c.failure)
    }

    @Test
    fun `maintenance failure stops the instance and recovery uses a new identity after expiry`() {
        publish(0, 1)
        val unavailable = AtomicBoolean()
        val faulty = object : DataSource by source {
            override fun getConnection(): Connection {
                if (unavailable.get()) throw SQLException("temporary PostgreSQL disconnection", "08006")
                return source.connection
            }
        }
        val config = earliest.copy(lease = Duration.ofMillis(900))
        val a = consumer(faulty, config)
        val batch = a.poll(wait = Duration.ZERO)
        unavailable.set(true)
        awaitCondition("Maintenance failure was not surfaced") { a.failure != null }
        assertThrows(ConsumerFailedException::class.java) { a.commit(batch) }
        assertThrows(ConsumerFailedException::class.java) { a.close() }
        assertEquals(0L, progress().getValue(0))
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second' WHERE member_id='${a.memberId}'")
        unavailable.set(false)
        assertThrows(IllegalStateException::class.java) { a.poll() }
        val b = consumer(config = config)
        assertNotEquals(a.memberId, b.memberId)
        val replay = b.poll(wait = Duration.ZERO)
        assertEquals(0L, replay.records.single().offset)
        b.commit(replay)
    }

    @Test
    fun `expired identity is rejected rather than silently rejoined`() {
        publish(0, 1)
        val a = consumer()
        val batch = a.poll(wait = Duration.ZERO)
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second' WHERE member_id='${a.memberId}'")
        assertThrows(OwnershipLostException::class.java) { a.commit(batch) }
        assertThrows(OwnershipLostException::class.java) { a.poll(wait = Duration.ZERO) }
        assertEquals(0L, progress().getValue(0))
        assertNotNull(a.failure)
    }

    @Test
    fun `scope cancellation wakes polling cleans membership and does not leak child jobs`() {
        val parent = SupervisorJob()
        val scope = CoroutineScope(Dispatchers.Default + parent)
        val c = consumer(scope = scope)
        Executors.newSingleThreadExecutor().use { workers ->
            val polling = workers.submit<ConsumerBatch> { c.poll(wait = Duration.ofSeconds(20)) }
            awaitCondition("Poll never acquired its initial cursor") { progress().size == 3 }
            scope.cancel()
            assertInstanceOf(CancellationException::class.java, assertThrows(ExecutionException::class.java) { polling.get(10, TimeUnit.SECONDS) }.cause)
            c.close()
            assertTrue(parent.children.none())
            assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_members WHERE member_id='${c.memberId}'"))
        }
    }

    @Test
    fun `closing consumer preserves caller scope and releases default lifecycle resources`() {
        val parent = SupervisorJob()
        val c = consumer(scope = CoroutineScope(Dispatchers.Default + parent))
        c.close()
        assertTrue(parent.isActive)
        assertTrue(parent.children.none())
        c.close()
        assertThrows(IllegalStateException::class.java) { c.poll() }
        source.assertReleased()
        parent.cancel()
    }

    @Test
    fun `close cancels a blocked read and completes graceful membership cleanup`() {
        val c = consumer(ds = named(source, "closing-read"))
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK TABLE jpgmq.topic_${topic.id} IN ACCESS EXCLUSIVE MODE") }
            Executors.newFixedThreadPool(2).use { workers ->
                val polling = workers.submit<ConsumerBatch> { c.poll(wait = Duration.ZERO) }
                try {
                    awaitBlocked("closing-read", pid(gate))
                    workers.submit { c.close() }.get(10, TimeUnit.SECONDS)
                    assertThrows(ExecutionException::class.java) { polling.get(10, TimeUnit.SECONDS) }
                    assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_members WHERE member_id='${c.memberId}'"))
                } finally { gate.rollback() }
            }
        }
        source.assertReleased()
    }

    @Test
    fun `idle waiting releases connections and close wakes it`() {
        val c = consumer()
        Executors.newSingleThreadExecutor().use { workers ->
            val polling = workers.submit<ConsumerBatch> { c.poll(wait = Duration.ofSeconds(20)) }
            awaitCondition("Poll did not initialize") { progress().size == 3 }
            c.close()
            assertThrows(ExecutionException::class.java) { polling.get(10, TimeUnit.SECONDS) }
            source.assertReleased()
        }
    }

    enum class StopAt { CHECKOUT, SETUP, PREPARE, BEFORE_COMMIT }

    @Timeout(25)
    @ParameterizedTest
    @CsvSource(
        "CHECKOUT,true", "CHECKOUT,false", "SETUP,true", "SETUP,false",
        "PREPARE,true", "PREPARE,false", "BEFORE_COMMIT,true", "BEFORE_COMMIT,false",
    )
    fun `stopped acknowledgement before commit reports no progress and replays`(point: StopAt, close: Boolean) {
        publish(0, 1)
        val parent = SupervisorJob()
        val caller = Thread.currentThread()
        val reached = CountDownLatch(1)
        val stopped = CountDownLatch(1)
        var armed = false
        var sent = false
        fun pause(at: StopAt) {
            if (at != point) return
            reached.countDown()
            check(stopped.await(5, TimeUnit.SECONDS))
        }
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                // During checkout there is no registered loan to abort. Leave proves stop has run.
                if (Thread.currentThread() !== caller) {
                    if (point == StopAt.CHECKOUT) stopped.countDown()
                    return raw
                }
                if (!armed) return raw
                pause(StopAt.CHECKOUT)
                return object : Connection by raw {
                    override fun createStatement() = raw.createStatement().also { pause(StopAt.SETUP) }

                    override fun prepareStatement(sql: String): PreparedStatement {
                        val statement = raw.prepareStatement(sql)
                        if (sql.startsWith("SELECT t.partition_count")) pause(StopAt.PREPARE)
                        if (sql != commitProgressSql) return statement
                        return object : PreparedStatement by statement {
                            override fun close() {
                                statement.close()
                                pause(StopAt.BEFORE_COMMIT)
                            }
                        }
                    }

                    override fun abort(executor: java.util.concurrent.Executor) {
                        raw.abort(executor)
                        stopped.countDown()
                    }

                    override fun commit() {
                        sent = true
                        raw.commit()
                    }
                }
            }
        }
        val config = earliest.copy(lease = Duration.ofDays(1))
        val client = consumer(ds, config, CoroutineScope(parent))
        val batch = client.poll(wait = Duration.ZERO)
        val before = progress()
        val failure = Executors.newSingleThreadExecutor().use { worker ->
            val stop = worker.submit {
                check(reached.await(5, TimeUnit.SECONDS))
                if (close) client.close() else parent.cancel()
            }
            try {
                armed = true
                runCatching { client.commit(batch) }.exceptionOrNull()
            } finally {
                stop.get(8, TimeUnit.SECONDS)
                client.close()
                parent.cancel()
            }
        }
        assertFalse(sent)
        assertFalse(batch.committed)
        assertNull(client.failure)
        assertEquals(before, progress())
        val replay = consumer(config = config).poll(wait = Duration.ZERO)
        assertEquals(batch.nextOffsets, replay.nextOffsets)
        assertEquals(0L, replay.records.single().offset)
        val error = assertInstanceOf(ConsumerCommitException::class.java, failure)
        assertEquals(ConsumerCommitOutcome.NOT_COMMITTED, error.outcome)
        if (close) assertEquals("Consumer is closed.", error.cause?.message)
        else assertInstanceOf(CancellationException::class.java, error.cause)
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `replay gap survives scope cancellation after rollback`(deletion: Boolean) {
        val parent = SupervisorJob()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                return object : Connection by raw {
                    override fun rollback() {
                        raw.rollback()
                        parent.cancel()
                    }
                }
            }
        }
        consumer().use { it.poll(wait = Duration.ZERO) }
        publish(0, 1)
        val boundary = if (deletion) "deletion_offset" else "next_offset"
        database.execute("UPDATE jpgmq.replay_floors SET $boundary=1 WHERE partition_id=0")
        val client = consumer(ds, scope = CoroutineScope(parent))
        if (deletion) {
            val error = assertThrows(DeletionHistoryGapException::class.java) { client.poll(wait = Duration.ZERO) }
            assertEquals(earliest.name, error.group)
            assertEquals(1L, error.deletionBoundary)
        } else {
            val error = assertThrows(RetentionGapException::class.java) { client.poll(wait = Duration.ZERO) }
            assertEquals(earliest.name, error.group)
            assertEquals(1L, error.replayFloor)
        }
        assertTrue(parent.isCancelled)
        assertEquals(0L, progress().getValue(0))
    }

    @Test
    fun `consumer commit response loss remains ambiguous whether server committed or not`() {
        for (actual in listOf(false, true)) {
            val armed = AtomicBoolean()
            val ds = object : DataSource by source {
                override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                    if (method.name == "commit" && armed.compareAndSet(true, false)) {
                        if (actual) target.commit()
                        throw SQLException("lost commit response", "08006")
                    }
                    invoke(target, method, args)
                }
            }
            val config = earliest.copy(name = "ambiguous-$actual")
            publish(0, 1)
            val c = consumer(ds, config)
            val batch = c.poll(maxRecords = 1, wait = Duration.ZERO)
            armed.set(true)
            val error = assertThrows(ConsumerCommitException::class.java) { c.commit(batch) }
            assertEquals(ConsumerCommitOutcome.UNKNOWN, error.outcome)
            assertEquals("08007", error.sqlState)
            assertEquals(if (actual) 1L else 0L, progress(config.name).getValue(0))
            assertThrows(ConsumerFailedException::class.java) { c.close() }
        }
    }

    @Test
    fun `cleanup failure after an acknowledged consumer commit reports committed outcome`() {
        publish(0, 1)
        val armed = AtomicBoolean()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                val result = invoke(target, method, args)
                if (method.name == "close" && armed.compareAndSet(true, false)) throw IllegalStateException("pool cleanup failed")
                result
            }
        }
        val c = consumer(ds)
        val batch = c.poll(wait = Duration.ZERO)
        armed.set(true)
        val error = assertThrows(ConsumerCommitException::class.java) { c.commit(batch) }
        assertEquals(ConsumerCommitOutcome.COMMITTED, error.outcome)
        assertEquals(1L, progress().getValue(0))
        assertThrows(ConsumerFailedException::class.java) { c.close() }
    }

    @Test
    fun `deferred database rejection of consumer commit is known not committed`() {
        publish(0, 1)
        val c = consumer()
        val batch = c.poll(wait = Duration.ZERO)
        database.execute("""
            CREATE FUNCTION jpgmq.reject_consumer_commit() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN RAISE EXCEPTION 'commit rejected' USING ERRCODE='23514'; END ${'$'}${'$'};
            CREATE CONSTRAINT TRIGGER reject_consumer_commit AFTER UPDATE ON jpgmq.group_assignments
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW WHEN (NEW.next_offset>0)
            EXECUTE FUNCTION jpgmq.reject_consumer_commit()
        """.trimIndent())
        val error = assertThrows(ConsumerCommitException::class.java) { c.commit(batch) }
        assertEquals(ConsumerCommitOutcome.NOT_COMMITTED, error.outcome)
        assertEquals(0L, progress().getValue(0))
        assertThrows(ConsumerFailedException::class.java) { c.close() }
    }

    @Test
    fun `real PostgreSQL access loss is terminal and a new membership recovers uncommitted delivery`() {
        publish(0, 1)
        val config = earliest.copy(lease = Duration.ofMillis(900))
        val old = consumer(config = config)
        val batch = old.poll(wait = Duration.ZERO)
        database.executeAsAdmin("ALTER ROLE ${database.name} NOLOGIN")
        try {
            awaitCondition("Database access failure was not surfaced") { old.failure != null }
            assertInstanceOf(SQLException::class.java, old.failure)
            assertThrows(ConsumerFailedException::class.java) { old.commit(batch) }
            assertThrows(ConsumerFailedException::class.java) { old.close() }
        } finally { database.executeAsAdmin("ALTER ROLE ${database.name} LOGIN") }
        val current = consumer(config = config)
        assertNotEquals(old.memberId, current.memberId)
        val replay = current.poll(wait = Duration.ofSeconds(4))
        assertEquals(0L, replay.records.single().offset)
        current.commit(replay)
    }

    @Test
    fun `backend termination during poll fails the instance without acknowledging records`() {
        publish(0, 1)
        val c = consumer(ds = named(source, "terminated-poll"))
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK TABLE jpgmq.topic_${topic.id} IN ACCESS EXCLUSIVE MODE") }
            Executors.newSingleThreadExecutor().use { workers ->
                val polling = workers.submit<ConsumerBatch> { c.poll(wait = Duration.ZERO) }
                try {
                    awaitBlocked("terminated-poll", pid(gate))
                    val backend = database.query("SELECT pid FROM pg_stat_activity WHERE application_name='terminated-poll' AND datname=current_database()").single().toInt()
                    database.executeAsAdmin("SELECT pg_terminate_backend($backend)")
                    assertInstanceOf(SQLException::class.java, assertThrows(ExecutionException::class.java) { polling.get(10, TimeUnit.SECONDS) }.cause)
                    assertNotNull(c.failure)
                } finally { gate.rollback() }
            }
        }
        assertThrows(ConsumerFailedException::class.java) { c.close() }
        val restarted = consumer()
        assertEquals(0L, restarted.poll(wait = Duration.ZERO).records.single().offset)
    }

    @Test
    fun `public consumer query and connection costs stay bounded by operations rather than records`() {
        publish(0, 1024)
        val queries = AtomicInteger()
        val active = AtomicInteger()
        val peak = AtomicInteger()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                val physical = source.connection
                peak.accumulateAndGet(active.incrementAndGet(), ::maxOf)
                val released = AtomicBoolean()
                return proxy(physical) { target, method, args ->
                    if (method.name == "close") {
                        try { invoke(target, method, args) }
                        finally { if (released.compareAndSet(false, true)) active.decrementAndGet() }
                    } else {
                        val result = invoke(target, method, args)
                        if (result is PreparedStatement) proxy<PreparedStatement>(result) { statement, operation, parameters ->
                            if (operation.name in listOf("execute", "executeQuery", "executeUpdate", "executeBatch")) queries.incrementAndGet()
                            invoke(statement, operation, parameters)
                        } else if (result is java.sql.Statement) proxy<java.sql.Statement>(result) { statement, operation, parameters ->
                            if (operation.name in listOf("execute", "executeQuery", "executeUpdate")) queries.incrementAndGet()
                            invoke(statement, operation, parameters)
                        } else result
                    }
                }
            }
        }
        val c = consumer(ds)
        val report = StringBuilder("Public consumer diagnostic: 3 logical partitions, 1024 records in partition 0, 1 consumer, unpooled connections\n")
        fun <T> measure(label: String, action: () -> T): T {
            queries.set(0)
            val start = System.nanoTime()
            return action().also { report.appendLine("$label: ${queries.get()} statements, ${(System.nanoTime() - start) / 1e6} ms including connection establishment/cleanup") }
        }
        val first = measure("first poll 256") { c.poll(maxRecords = 256, wait = Duration.ZERO) }
        measure("commit 256") { c.commit(first) }
        val second = measure("steady poll 256") { c.poll(maxRecords = 256, wait = Duration.ZERO) }
        measure("commit next 256") { c.commit(second) }
        measure("repeat older commit") { c.commit(first) }
        repeat(2) { val batch = c.poll(maxRecords = 256, wait = Duration.ZERO); c.commit(batch) }
        measure("empty poll 3 partitions") { assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty()) }
        assertEquals(0, active.get())
        assertTrue(peak.get() <= 2)
        c.close()
        assertEquals(0, active.get())
        report.appendLine("peak concurrent consumer connections: ${peak.get()}; connections retained after processing calls/close: ${active.get()}")
        Files.createDirectories(Path.of("build/consumer"))
        Files.writeString(Path.of("build/consumer/costs.txt"), report)
    }

    @Test
    fun `consumer rejects a mismatched topic descriptor before registering membership`() {
        val wrong = Topic(topic.id, topic.config.copy(name = "different-topic"))
        val parent = SupervisorJob()
        assertThrows(IllegalArgumentException::class.java) {
            Consumer(source, wrong, earliest, CoroutineScope(Dispatchers.Default + parent))
        }
        assertTrue(parent.children.none())
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_members"))
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.consumer_groups"))
        parent.cancel()
        source.assertReleased()
    }

    @Test
    fun `consumer preserves a stricter caller statement timeout`() {
        publish(0, 1)
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                val physical = source.connection.apply {
                    createStatement().use { it.execute("SET statement_timeout='1s'") }
                }
                return proxy(physical) { target, method, args ->
                    val sql = args?.firstOrNull() as? String
                    if (method.name == "prepareStatement" && sql?.startsWith("WITH candidates") == true) {
                        val changed = args.copyOf()
                        @Suppress("UNCHECKED_CAST")
                        (changed as Array<Any?>)[0] = "SELECT r.* FROM ($sql) r CROSS JOIN (SELECT pg_sleep(3)) delay"
                        invoke(target, method, changed)
                    } else invoke(target, method, args)
                }
            }
        }
        val c = consumer(ds)
        assertEquals("57014", assertThrows(SQLException::class.java) { c.poll(wait = Duration.ZERO) }.sqlState)
        assertNotNull(c.failure)
        assertThrows(ConsumerFailedException::class.java) { c.close() }
    }

    @Test
    fun `close does not abort graceful leave already running after parent cancellation`() {
        val arm = AtomicBoolean()
        val leaving = CountDownLatch(1)
        val release = CountDownLatch(1)
        val aborted = AtomicInteger()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                if (arm.get() && method.name == "abort") aborted.incrementAndGet()
                if (arm.get() && method.name == "prepareStatement" && (args?.firstOrNull() as? String)?.contains("NO KEY UPDATE") == true) {
                    leaving.countDown()
                    assertTrue(release.await(5, TimeUnit.SECONDS))
                }
                invoke(target, method, args)
            }
        }
        val parent = SupervisorJob()
        val scope = CoroutineScope(Dispatchers.Default + parent)
        val c = consumer(ds, scope = scope)
        arm.set(true)
        scope.cancel()
        assertTrue(leaving.await(5, TimeUnit.SECONDS))
        val closingThread = AtomicReference<Thread>()
        Executors.newSingleThreadExecutor().use { workers ->
            val closing = workers.submit {
                closingThread.set(Thread.currentThread())
                c.close()
            }
            try {
                awaitCondition("Close did not reach its maintenance join") {
                    closingThread.get()?.state == Thread.State.TIMED_WAITING || closingThread.get()?.state == Thread.State.WAITING
                }
                assertEquals(0, aborted.get())
                release.countDown()
                closing.get(10, TimeUnit.SECONDS)
            } finally { release.countDown() }
        }
        assertNull(c.failure)
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_members WHERE member_id='${c.memberId}'"))
        assertTrue(parent.children.none())
        source.assertReleased()
    }

    @Test
    fun `unexpected pool failure stops the instance instead of leaving maintenance authority alive`() {
        val unavailable = AtomicBoolean()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                check(!unavailable.get()) { "pool unavailable" }
                return source.connection
            }
        }
        val c = consumer(ds)
        unavailable.set(true)
        assertThrows(IllegalStateException::class.java) { c.poll(wait = Duration.ZERO) }
        assertNotNull(c.failure)
        unavailable.set(false)
        assertThrows(ConsumerFailedException::class.java) { c.poll(wait = Duration.ZERO) }
        assertThrows(ConsumerFailedException::class.java) { c.close() }
    }

    @Test
    fun `interruption after a poll transaction commits replays the undelivered batch`() {
        val armed = AtomicBoolean()
        val foreground = Thread.currentThread()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                val result = invoke(target, method, args)
                if (method.name == "commit" && Thread.currentThread() === foreground && armed.compareAndSet(true, false)) {
                    foreground.interrupt()
                }
                result
            }
        }
        val c = consumer(ds)
        assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty())
        publish(0, 2)
        armed.set(true)
        try {
            assertThrows(InterruptedException::class.java) { c.poll(maxRecords = 1, wait = Duration.ZERO) }
        } finally { Thread.interrupted() }
        assertNull(c.failure)
        assertEquals(0L, progress().getValue(0))
        val replay = c.poll(maxRecords = 1, wait = Duration.ZERO)
        assertEquals(0L, replay.records.single().offset)
        c.commit(replay)
        val next = c.poll(wait = Duration.ZERO)
        assertEquals(1L, next.records.single().offset)
        c.commit(next)
    }

    @Test
    fun `bootstrap inspection failure terminates membership like other foreground operations`() {
        val unavailable = AtomicBoolean()
        val foreground = Thread.currentThread()
        val failure = IllegalStateException("pool unavailable")
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                if (Thread.currentThread() === foreground && unavailable.get()) throw failure
                return source.connection
            }
        }
        val c = consumer(ds)
        unavailable.set(true)
        try {
            assertSame(failure, assertThrows(IllegalStateException::class.java) { c.bootstrapProgress() })
        } finally { unavailable.set(false) }
        assertSame(failure, c.failure)
        assertThrows(ConsumerFailedException::class.java) { c.poll(wait = Duration.ZERO) }
        assertThrows(ConsumerFailedException::class.java) { c.close() }
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_members WHERE member_id='${c.memberId}'"))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `failed connection close releases consumer transactions and idle reads`(committing: Boolean) {
        publish(0, 1)
        val armed = AtomicBoolean()
        val foreground = Thread.currentThread()
        val ds = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                if (method.name == "close" && Thread.currentThread() === foreground && armed.compareAndSet(true, false)) {
                    throw SQLException("close failed before releasing connection", "08006")
                }
                invoke(target, method, args)
            }
        }
        val c = consumer(ds)
        val batch = c.poll(wait = Duration.ZERO)
        if (!committing) {
            c.commit(batch)
            assertTrue(c.poll(wait = Duration.ZERO).records.isEmpty())
        }
        armed.set(true)
        if (committing) {
            val failure = assertThrows(ConsumerCommitException::class.java) { c.commit(batch) }
            assertEquals(ConsumerCommitOutcome.COMMITTED, failure.outcome)
        } else {
            assertThrows(SQLException::class.java) { c.poll(wait = Duration.ZERO) }
        }
        assertEquals(1L, progress().getValue(0))
        assertThrows(ConsumerFailedException::class.java) { c.close() }
        source.assertReleased()
    }

    private fun consumer(ds: DataSource = source, config: GroupConfig = earliest, scope: CoroutineScope? = null): Consumer =
        Consumer(ds, topic, config, scope).also(consumers::add)
    private fun publish(partition: Int, count: Int) = Publisher(source, topic).publish(List(count) { PublishRecord(byteArrayOf(1), partition = partition) })
    private fun ownership(): Map<Int, String> = database.query("SELECT partition_id || ':' || member_id FROM jpgmq.group_assignments WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='workers') ORDER BY partition_id")
        .associate { val (partition, member) = it.split(':'); partition.toInt() to member }
    private fun progress(name: String = "workers"): Map<Int, Long> = database.query("SELECT partition_id || ':' || next_offset FROM jpgmq.group_assignments WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='$name') AND next_offset IS NOT NULL ORDER BY partition_id")
        .associate { val (partition, offset) = it.split(':'); partition.toInt() to offset.toLong() }
    private fun <T> transaction(block: (Connection) -> T): T = source.connection.use { connection ->
        connection.autoCommit = false
        try { block(connection).also { connection.commit() } }
        catch (error: Throwable) { connection.rollback(); throw error }
    }
    private fun named(delegate: DataSource, name: String): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection = delegate.connection.apply {
            createStatement().use { it.execute("SET application_name='$name'") }
        }
    }
    private fun pid(connection: Connection): Int = connection.createStatement().use { statement ->
        statement.executeQuery("SELECT pg_backend_pid()").use { rows -> check(rows.next()); rows.getInt(1) }
    }
    private fun awaitBlocked(name: String, blocker: Int) = awaitCondition("$name did not block on $blocker") {
        database.query("""
            WITH RECURSIVE waiting(pid) AS (
                SELECT pid FROM pg_stat_activity WHERE application_name='$name' AND datname=current_database()
                UNION SELECT unnest(pg_blocking_pids(pid)) FROM waiting
            ) SELECT count(*) FROM waiting WHERE pid=$blocker
        """.trimIndent()).single() != "0"
    }
    private fun awaitCondition(message: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            if (condition()) return
            Thread.yield()
        }
        fail<Unit>(message)
    }
    private inline fun <reified T> proxy(target: T, crossinline handler: (T, java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(target, method, args) } as T
    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try {
        method.invoke(target, *(args ?: emptyArray()))
    } catch (error: InvocationTargetException) { throw error.cause!! }
}
