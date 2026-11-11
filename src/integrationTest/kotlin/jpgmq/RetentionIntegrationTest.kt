package jpgmq

import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class RetentionIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val consumers = mutableListOf<Consumer>()

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("retained", 3, retention = Duration.ofHours(1))) }
    }

    @AfterEach
    fun cleanup() {
        try {
            consumers.forEach { consumer ->
                try { consumer.close() } catch (error: ConsumerFailedException) { assertNotNull(consumer.failure, error.toString()) }
            }
        } finally { if (::database.isInitialized) database.close() }
    }

    @Test
    fun `retention is measured conservatively from database seal time and preserves active and fresh windows`() {
        publish(0, 3)
        rotate(1)
        assertFalse(Retention.reclaim(source, topic))
        assertEquals(listOf(0L, 0L, 0L), floors())
        // Fixture aging uses server time; production never changes seal timestamps.
        expire(0)
        publish(1, 2)
        rotate(2)
        publish(2, 1)
        assertTrue(Retention.reclaim(source, topic))
        assertFalse(Retention.reclaim(source, topic))
        assertEquals(listOf(3L, 0L, 0L), floors())
        assertEquals(listOf("0:reclaimed", "1:sealed", "2:active"), states())
        assertEquals(listOf("1", "2"), database.query("SELECT window_id FROM jpgmq.topic_${topic.id} ORDER BY window_id, record_offset").distinct())
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 hour' WHERE topic_id=${topic.id} AND window_id=1")
        assertTrue(Retention.reclaim(source, topic)) // Exact inclusive age boundary, not a client clock.
        assertEquals(listOf(3L, 2L, 0L), floors())
        assertFalse(Retention.reclaim(source, topic))
        assertTrue(exists(2))
    }

    @Test
    fun `an expired later window cannot leapfrog an unexpired prefix`() {
        publish(0, 1)
        rotate(1)
        publish(1, 1)
        rotate(2)
        expire(1) // Deliberately nonmonotonic fixture ages must not create a hole in replay validity.
        assertFalse(Retention.reclaim(source, topic))
        assertEquals(listOf(0L, 0L, 0L), floors())
        assertTrue(exists(0))
        assertTrue(exists(1))
        expire(0)
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(listOf(1L, 0L, 0L), floors())
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(listOf(1L, 1L, 0L), floors())
    }

    @Test
    fun `consecutive windows use exclusive per partition ends and empty windows do not invent progress`() {
        publish(0, 2)
        rotate(1)
        publish(1, 4)
        rotate(2)
        rotate(3) // Empty sealed window.
        publish(0, 1)
        publish(2, 2)
        expire()
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(listOf(2L, 0L, 0L), floors())
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(listOf(2L, 4L, 0L), floors())
        val versions = database.query("SELECT xmin::text FROM jpgmq.replay_floors ORDER BY partition_id")
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(versions, database.query("SELECT xmin::text FROM jpgmq.replay_floors ORDER BY partition_id"))
        assertFalse(Retention.reclaim(source, topic))
        assertEquals(listOf("0:reclaimed", "1:reclaimed", "2:reclaimed", "3:active"), states())
        assertEquals(listOf("9"), database.query("SELECT count(*) FROM jpgmq.window_partition_ends"))
        PartitionReader(source, topic).use { reader ->
            assertEquals(2L, reader.read(0, 2).records.single().offset)
            assertTrue(reader.read(1, 4).records.isEmpty())
            assertEquals(listOf(0L, 1L), reader.read(2, 0).records.map { it.offset })
        }
    }

    @Test
    fun `earliest and latest initialize after invalidation even before physical deletion`() {
        publish(0, 2)
        publish(1, 3)
        rotate(1)
        publish(0, 2)
        expire()
        assertEquals(0L, transaction { Retention.publishFloor(it, topic) })
        assertTrue(exists(0))
        val early = group("early", InitialOffset.EARLIEST)
        val late = group("late", InitialOffset.LATEST)
        assertEquals(mapOf(0 to 2L, 1 to 3L, 2 to 0L), initialize(early))
        assertEquals(mapOf(0 to 4L, 1 to 3L, 2 to 0L), initialize(late))
        assertTrue(Retention.reclaim(source, topic))
        publish(0, 1)
        Consumer(source, topic, GroupConfig("public", InitialOffset.EARLIEST)).use { consumer ->
            val batch = consumer.poll(wait = Duration.ZERO)
            assertEquals(listOf(2L, 3L, 4L), batch.records.map { it.offset })
            consumer.commit(batch)
        }
        Consumer(source, topic, GroupConfig("public", InitialOffset.EARLIEST)).use { consumer ->
            assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty())
            publish(0, 1)
            val batch = consumer.poll(wait = Duration.ZERO)
            assertEquals(5L, batch.records.single().offset)
            consumer.commit(batch)
        }
    }

    @Test
    fun `empty reads and polls below floors fail and sparse valid cursors progress by offsets`() {
        publish(0, 2)
        rotate(1)
        publish(0, 4)
        database.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE record_offset IN (2,4)") // Sparse fixture only.
        expire()
        Retention.reclaim(source, topic)
        PartitionReader(source, topic).use { reader ->
            val failure = assertThrows(RetentionGapException::class.java) { reader.read(0, 1) }
            assertEquals(topic.id, failure.topicId)
            assertEquals(0, failure.partition)
            assertEquals(1L, failure.nextOffset)
            assertEquals(2L, failure.replayFloor)
            assertTrue(failure.message!!.contains("Explicitly reset"))
            val batch = reader.read(0, 2, ReadLimits(1))
            assertEquals(3L, batch.records.single().offset)
            assertEquals(4L, batch.nextOffset)
            assertEquals(6L, reader.read(0, 4).nextOffset)
            assertEquals(100L, reader.read(0, 100).nextOffset)
        }
        PartitionPoller(source, topic, mapOf(0 to 0L, 1 to 0L)).use { poller ->
            assertThrows(RetentionGapException::class.java) { poller.poll(ReadLimits(1)) }
        }
        rotate(2)
        expire()
        Retention.reclaim(source, topic)
        PartitionReader(source, topic).use { reader ->
            assertThrows(RetentionGapException::class.java) { reader.read(0, 5) }
            assertTrue(reader.read(0, 6).records.isEmpty())
        }
    }

    @Test
    fun `outstanding public multi partition batch cannot bridge expired history or partially commit`() {
        publish(0, 2)
        val consumer = consumer("lagging")
        rotate(1)
        publish(1, 2)
        val delivered = consumer.poll(wait = Duration.ZERO)
        assertEquals(setOf(0, 1), delivered.records.map { it.partition }.toSet())
        expire()
        assertTrue(Retention.reclaim(source, topic))
        assertThrows(RetentionGapException::class.java) { consumer.commit(delivered) }
        assertEquals(listOf("0", "0", "0"), database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
        assertNotNull(consumer.failure)
        val restarted = consumer("lagging")
        assertThrows(RetentionGapException::class.java) { restarted.poll(wait = Duration.ZERO) }
        val fresh = consumer("fresh")
        val batch = fresh.poll(wait = Duration.ZERO)
        assertEquals(listOf(1, 1), batch.records.map { it.partition })
        fresh.commit(batch)
    }

    @Test
    fun `an idle initialized group detects expiry on empty polling and never silently resets`() {
        val consumer = consumer("idle")
        assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty())
        publish(0, 1)
        rotate(1)
        expire()
        assertTrue(Retention.reclaim(source, topic))
        assertThrows(RetentionGapException::class.java) { consumer.poll(wait = Duration.ZERO) }
        assertEquals(listOf("0", "0", "0"), database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
    }

    @Test
    fun `public committed batches at the floor can be repeated and consumers resume normally`() {
        publish(0, 1)
        val consumer = consumer("current")
        val batch = consumer.poll(wait = Duration.ZERO)
        consumer.commit(batch)
        rotate(1)
        expire()
        Retention.reclaim(source, topic)
        consumer.commit(batch)
        assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty())
        publish(0, 1)
        val next = consumer.poll(wait = Duration.ZERO)
        assertEquals(1L, next.records.single().offset)
        consumer.commit(next)
        consumer.commit(batch)
        consumer.close()
        val replacement = consumer("current")
        assertTrue(replacement.poll(wait = Duration.ZERO).records.isEmpty())
    }

    @Test
    fun `floor publication rolls back with metadata and rejects malformed bounds atomically`() {
        publish(0, 2)
        rotate(1)
        expire()
        source.connection.use { connection ->
            connection.autoCommit = false
            assertEquals(0L, Retention.publishFloor(connection, topic))
            assertEquals(listOf(0L, 0L, 0L), floors())
            connection.rollback()
            assertFalse(connection.isClosed)
        }
        assertEquals(listOf("0:sealed", "1:active"), states())
        database.execute("DELETE FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id} AND partition_id=2")
        assertThrows(IllegalStateException::class.java) { transaction { Retention.publishFloor(it, topic) } }
        assertEquals(listOf(0L, 0L, 0L), floors())
        assertTrue(exists(0))
        database.execute("INSERT INTO jpgmq.window_partition_ends VALUES (${topic.id},0,2,0)")
        assertTrue(Retention.reclaim(source, topic))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `commit and retention serialize in either order without validating a stale floor`(floorFirst: Boolean) {
        publish(0, 2)
        publish(1, 1)
        val membership = group("racing", InitialOffset.EARLIEST)
        val generations = tokens(membership)
        initialize(membership)
        rotate(1)
        expire()
        source.connection.use { first ->
            first.autoCommit = false
            Executors.newSingleThreadExecutor().use { workers ->
                val request = mapOf(0 to OffsetCommit(generations.getValue(0), 2), 1 to OffsetCommit(generations.getValue(1), 1))
                if (floorFirst) {
                    assertEquals(0L, Retention.publishFloor(first, topic))
                    val commit = workers.submit<Int> { transaction(named("waiting-commit")) { GroupProgress.commit(it, membership.second, request) } }
                    try {
                        awaitBlocked("waiting-commit", pid(first))
                        first.commit()
                        assertInstanceOf(RetentionGapException::class.java, assertThrows(ExecutionException::class.java) { commit.get(10, TimeUnit.SECONDS) }.cause)
                        assertEquals(listOf("0", "0", "0"), database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
                    } finally { first.rollback() }
                } else {
                    assertEquals(2, GroupProgress.commit(first, membership.second, request))
                    val retention = workers.submit<Long?> { transaction(named("waiting-retention")) { Retention.publishFloor(it, topic) } }
                    try {
                        awaitBlocked("waiting-retention", pid(first))
                        // Floor locks never block independent publishing or another group.
                        publish(2, 1)
                        initialize(group("independent", InitialOffset.LATEST))
                        first.commit()
                        assertEquals(0L, retention.get(10, TimeUnit.SECONDS))
                        assertEquals(mapOf(0 to 2L, 1 to 1L, 2 to 0L), transaction { GroupProgress.read(it, membership.first, setOf(0, 1, 2)) })
                    } finally { first.rollback() }
                }
            }
        }
        assertTrue(Retention.reclaim(source, topic))
    }

    @Test
    fun `in flight read pins replay validity but readers starting after invalidation see the new floor`() {
        publish(0, 2)
        rotate(1)
        expire()
        source.connection.use { reading ->
            reading.autoCommit = false
            PartitionReader(source, topic).use { reader ->
                assertEquals(2, reader.read(reading, 0, 0, ReadLimits()).records.size)
                Executors.newSingleThreadExecutor().use { workers ->
                    val retention = workers.submit<Long?> { transaction(named("reader-retention")) { Retention.publishFloor(it, topic) } }
                    try {
                        awaitBlocked("reader-retention", pid(reading))
                        assertEquals(listOf(0L, 0L, 0L), floors())
                        reading.commit()
                        assertEquals(0L, retention.get(10, TimeUnit.SECONDS))
                    } finally { reading.rollback() }
                }
            }
        }
        assertTrue(Retention.reclaim(source, topic))
        publish(0, 1)
        rotate(2)
        expire()
        source.connection.use { invalidating ->
            invalidating.autoCommit = false
            assertEquals(1L, Retention.publishFloor(invalidating, topic)) // Staged floor 3; readers' initial snapshot still sees 2.
            Executors.newSingleThreadExecutor().use { workers ->
                val read = workers.submit<ReadBatch> { PartitionReader(named("waiting-reader"), topic).use { it.read(0, 2) } }
                try {
                    awaitBlocked("waiting-reader", pid(invalidating))
                    invalidating.commit()
                    assertInstanceOf(RetentionGapException::class.java, assertThrows(ExecutionException::class.java) { read.get(10, TimeUnit.SECONDS) }.cause)
                } finally { invalidating.rollback() }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `interrupted concurrent detach is finalized while new publishers and valid readers remain independent`(terminate: Boolean) {
        publish(0, 2)
        rotate(1)
        publish(0, 1)
        expire()
        source.connection.use { oldSnapshot ->
            oldSnapshot.autoCommit = false
            query(oldSnapshot, "SELECT count(*) FROM jpgmq.topic_${topic.id}") // Raw old transaction, not a library consumer.
            Executors.newSingleThreadExecutor().use { workers ->
                val maintenance = workers.submit<Boolean> { Retention.reclaim(named("detaching"), topic) }
                try {
                    awaitCondition("detach never entered its durable pending phase") { pending() }
                    val detacher = database.query("SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name='detaching' AND query LIKE 'ALTER TABLE%CONCURRENTLY%' AND state='active'").single().toInt()
                    awaitBlocked("detaching", pid(oldSnapshot))
                    assertEquals(listOf(2L, 0L, 0L), floors())
                    assertFalse(Retention.reclaim(source, topic))
                    publish(0, 1)
                    PartitionReader(source, topic).use { reader ->
                        assertEquals(listOf(2L, 3L), reader.read(0, 2).records.map { it.offset })
                        assertThrows(RetentionGapException::class.java) { reader.read(0, 0) }
                    }
                    val other = transaction { Jpgmq.createTopic(it, TopicConfig("other", 1, retention = Duration.ofHours(1))) }
                    Publisher(source, other).publish(PublishRecord(byteArrayOf(1)))
                    transaction { StorageWindows.provision(it, other, 1) }
                    transaction { StorageWindows.activate(it, other, 1) }
                    expire(target = other)
                    assertTrue(Retention.reclaim(source, other))
                    assertFalse(database.query("SELECT mode FROM pg_locks WHERE pid=$detacher AND relation='jpgmq.topic_${topic.id}'::regclass").contains("AccessExclusiveLock"))
                    database.execute("SELECT pg_${if (terminate) "terminate_backend" else "cancel_backend"}($detacher)")
                    assertThrows(ExecutionException::class.java) { maintenance.get(10, TimeUnit.SECONDS) }
                    assertTrue(pending())
                    assertEquals(listOf("0:reclaiming", "1:active"), states())
                } finally {
                    oldSnapshot.rollback()
                }
            }
        }
        assertTrue(Retention.reclaim(source, topic))
        assertFalse(exists(0))
        assertFalse(pending())
        assertEquals(listOf("0:reclaimed", "1:active"), states())
        assertFalse(Retention.reclaim(source, topic))
    }

    @Test
    fun `concurrent maintainers reclaim each window once and preserve topic and group isolation`() {
        for (window in 1L..4L) {
            publish((window % 3).toInt(), 2)
            rotate(window)
        }
        expire()
        val start = CyclicBarrier(6)
        Executors.newFixedThreadPool(6).use { workers ->
            val completed = List(6) { workers.submit(Callable {
                start.await(10, TimeUnit.SECONDS)
                (1..10).count { Retention.reclaim(source, topic) }
            }) }.sumOf { it.get(20, TimeUnit.SECONDS) }
            assertEquals(4, completed)
        }
        assertEquals(4, states().count { it.endsWith(":reclaimed") })
        assertEquals(listOf(2L, 4L, 2L), floors())
        assertEquals(listOf("1"), database.query("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass"))
    }

    @Test
    fun `failure after publication before detach resumes without restoring invalid history`() {
        publish(0, 1)
        rotate(1)
        expire()
        var connections = 0
        val failing = object : DataSource by source {
            override fun getConnection(): Connection {
                if (++connections == 2) throw SQLException("injected lost DDL connection", "08006")
                return source.connection
            }
        }
        assertThrows(SQLException::class.java) { Retention.reclaim(failing, topic) }
        assertEquals(listOf(1L, 0L, 0L), floors())
        assertTrue(exists(0))
        assertEquals(listOf("0:reclaiming", "1:active"), states())
        assertTrue(Retention.reclaim(source, topic))
    }

    @Test
    fun `failure after detach before drop is recoverable without repeating detach`() {
        publish(0, 1)
        rotate(1)
        expire()
        database.executeAsAdmin("""
            CREATE FUNCTION public.reject_retention_drop() RETURNS event_trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN RAISE EXCEPTION 'injected drop failure' USING ERRCODE='23514'; END ${'$'}${'$'};
            CREATE EVENT TRIGGER reject_retention_drop ON ddl_command_start WHEN TAG IN ('DROP TABLE')
            EXECUTE FUNCTION public.reject_retention_drop()
        """.trimIndent())
        assertEquals("23514", assertThrows(SQLException::class.java) { Retention.reclaim(source, topic) }.sqlState)
        assertTrue(exists(0))
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM pg_inherits WHERE inhrelid='jpgmq.topic_${topic.id}_w0'::regclass"))
        assertEquals(listOf(1L, 0L, 0L), floors())
        database.executeAsAdmin("DROP EVENT TRIGGER reject_retention_drop; DROP FUNCTION public.reject_retention_drop()")
        assertTrue(Retention.reclaim(source, topic))
    }

    @Test
    fun `drop and final metadata roll back together and missing table cleanup also recovers`() {
        publish(0, 1)
        rotate(1)
        expire()
        database.execute("""
            CREATE FUNCTION jpgmq.reject_reclaimed() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN RAISE EXCEPTION 'injected metadata failure' USING ERRCODE='23514'; END ${'$'}${'$'};
            CREATE TRIGGER reject_reclaimed BEFORE UPDATE OF state ON jpgmq.storage_windows
            FOR EACH ROW WHEN (NEW.state='reclaimed') EXECUTE FUNCTION jpgmq.reject_reclaimed()
        """.trimIndent())
        assertEquals("23514", assertThrows(SQLException::class.java) { Retention.reclaim(source, topic) }.sqlState)
        assertTrue(exists(0)) // DROP rolled back with its completion metadata.
        assertEquals(listOf("0:reclaiming", "1:active"), states())
        assertEquals(listOf(1L, 0L, 0L), floors())
        database.execute("DROP TRIGGER reject_reclaimed ON jpgmq.storage_windows; DROP FUNCTION jpgmq.reject_reclaimed()")
        database.execute("DROP TABLE jpgmq.topic_${topic.id}_w0") // Recover an already missing physical object too.
        assertTrue(Retention.reclaim(source, topic))
        assertFalse(Retention.reclaim(source, topic))
    }

    @Test
    fun `backend loss before floor commit restores replay validity and permits retry`() {
        publish(0, 1)
        rotate(1)
        expire()
        source.connection.use { connection ->
            connection.autoCommit = false
            Retention.publishFloor(connection, topic)
            database.execute("SELECT pg_terminate_backend(${pid(connection)})")
            assertThrows(SQLException::class.java) { connection.commit() }
        }
        assertEquals(listOf(0L, 0L, 0L), floors())
        assertEquals(listOf("0:sealed", "1:active"), states())
        PartitionReader(source, topic).use { assertEquals(0L, it.read(0, 0).records.single().offset) }
        assertTrue(Retention.reclaim(source, topic))
    }

    @Test
    fun `paused validated progress loses its lock on backend death and cannot later commit`() {
        publish(0, 1)
        val membership = group("paused", InitialOffset.EARLIEST)
        initialize(membership)
        rotate(1)
        expire()
        source.connection.use { paused ->
            paused.autoCommit = false
            GroupProgress.commit(paused, membership.second, mapOf(0 to OffsetCommit(tokens(membership).getValue(0), 1)))
            Executors.newSingleThreadExecutor().use { workers ->
                val maintenance = workers.submit<Boolean> { Retention.reclaim(named("paused-retention"), topic) }
                try {
                    awaitBlocked("paused-retention", pid(paused))
                    database.execute("SELECT pg_terminate_backend(${pid(paused)})")
                    assertTrue(maintenance.get(10, TimeUnit.SECONDS))
                    assertThrows(SQLException::class.java) { paused.commit() }
                } finally { try { paused.rollback() } catch (_: SQLException) { } }
            }
        }
        assertEquals(listOf("0", "0", "0"), database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
        assertThrows(RetentionGapException::class.java) { initialize(membership) }
    }

    @Test
    fun `compacted unlimited and extremely long retention do not reclaim and invalid calls preserve ownership`() {
        for ((index, config) in listOf(
            TopicConfig("compacted", 1, compacted = true, retention = Duration.ofMillis(1)),
            TopicConfig("unlimited", 1),
            TopicConfig("long", 1, retention = Duration.ofMillis(Long.MAX_VALUE)),
        ).withIndex()) {
            val t = transaction { Jpgmq.createTopic(it, config) }
            Publisher(source, t).publish(PublishRecord(byteArrayOf(index.toByte()), byteArrayOf(1)))
            transaction { StorageWindows.provision(it, t, 1) }
            transaction { StorageWindows.activate(it, t, 1) }
            expire(target = t)
            assertFalse(Retention.reclaim(source, t))
            assertEquals(listOf("0"), database.query("SELECT next_offset FROM jpgmq.replay_floors WHERE topic_id=${t.id}"))
        }
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { Retention.publishFloor(connection, topic) }
            connection.autoCommit = false
            connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            assertThrows(IllegalArgumentException::class.java) { Retention.publishFloor(connection, topic) }
            connection.rollback()
            connection.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
            assertThrows(IllegalArgumentException::class.java) { Retention.publishFloor(connection, topic.copy(config = topic.config.copy(name = "mismatch"))) }
            connection.rollback()
            assertFalse(connection.isClosed)
        }
        assertEquals("23514", assertThrows(SQLException::class.java) { database.execute("UPDATE jpgmq.replay_floors SET next_offset=-1 WHERE topic_id=${topic.id}") }.sqlState)
        assertEquals("23503", assertThrows(SQLException::class.java) { database.execute("INSERT INTO jpgmq.replay_floors VALUES (${topic.id},99,0)") }.sqlState)
        source.assertReleased()
    }

    @Test
    fun `V6 upgrade adds zero floors without changing stored progress records or window boundaries`() {
        TestDatabase().use { old ->
            val ds = old.dataSource()
            Flyway.configure().dataSource(ds).schemas("jpgmq").defaultSchema("jpgmq").locations("classpath:jpgmq/db/migration").target("6").load().migrate()
            val t = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("upgraded", 2, retention = Duration.ofHours(1))) }
            Publisher(ds, t).publish(List(3) { PublishRecord(byteArrayOf(1), partition = 0) })
            transaction(ds) { StorageWindows.provision(it, t, 1) }
            transaction(ds) { StorageWindows.activate(it, t, 1) }
            val legacy = transaction(ds) { connection ->
                ConsumerGroups.create(connection, t, GroupConfig("legacy", InitialOffset.EARLIEST)).also { group ->
                    sql(connection, "UPDATE jpgmq.group_assignments SET next_offset=1 WHERE group_id=${group.id} AND partition_id=0")
                }
            }
            old.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE state='sealed'")
            Jpgmq.initialize(ds)
            assertEquals(listOf("0", "0"), old.query("SELECT next_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
            assertEquals(listOf("3"), old.query("SELECT count(*) FROM jpgmq.topic_${t.id}"))
            assertTrue(Retention.reclaim(ds, t))
            assertEquals(listOf("3", "0"), old.query("SELECT next_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
            assertEquals(listOf("1"), old.query("SELECT next_offset FROM jpgmq.group_assignments WHERE group_id=${legacy.id} AND partition_id=0"))
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `initialization and floor publication establish a consistent starting boundary`(floorFirst: Boolean) {
        publish(0, 2)
        val membership = group("initializing", if (floorFirst) InitialOffset.EARLIEST else InitialOffset.LATEST)
        val generations = tokens(membership)
        rotate(1)
        expire()
        source.connection.use { first ->
            first.autoCommit = false
            Executors.newSingleThreadExecutor().use { workers ->
                try {
                    if (floorFirst) {
                        assertEquals(0L, Retention.publishFloor(first, topic))
                        val init = workers.submit<Map<Int, Long>> { transaction(named("waiting-init")) { GroupProgress.initialize(it, membership.second, generations) } }
                        awaitBlocked("waiting-init", pid(first))
                        publish(0, 1)
                        first.commit()
                        assertEquals(2L, init.get(10, TimeUnit.SECONDS).getValue(0))
                    } else {
                        assertEquals(2L, GroupProgress.initialize(first, membership.second, generations).getValue(0))
                        val retention = workers.submit<Long?> { transaction(named("init-retention")) { Retention.publishFloor(it, topic) } }
                        awaitBlocked("init-retention", pid(first))
                        publish(0, 1)
                        first.commit()
                        assertEquals(0L, retention.get(10, TimeUnit.SECONDS))
                    }
                } finally { first.rollback() }
            }
        }
        assertTrue(Retention.reclaim(source, topic))
        val positions = initialize(membership)
        assertEquals(2L, positions.getValue(0))
        PartitionReader(source, topic).use { reader ->
            assertEquals(2L, reader.read(0, positions.getValue(0)).records.single().offset)
        }
    }

    @Test
    fun `closing a poller cancels a blocked floor validation and releases its transaction`() {
        source.connection.use { floor ->
            floor.autoCommit = false
            sql(floor, "SELECT 1 FROM jpgmq.replay_floors WHERE topic_id=${topic.id} FOR UPDATE")
            PartitionPoller(named("cancel-floor"), topic, mapOf(0 to 0L)).use { poller ->
                Executors.newSingleThreadExecutor().use { workers ->
                    val read = workers.submit<PollBatch> { poller.poll() }
                    try {
                        awaitBlocked("cancel-floor", pid(floor))
                        poller.close()
                        assertInstanceOf(java.util.concurrent.CancellationException::class.java, assertThrows(ExecutionException::class.java) { read.get(5, TimeUnit.SECONDS) }.cause)
                        assertEquals(listOf("0"), database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='cancel-floor' AND state='idle in transaction'"))
                    } finally { floor.rollback() }
                }
            }
        }
        source.assertReleased()
    }

    @Test
    fun `an internal poll transaction failure cannot advance its uninterrupted cursors`() {
        publish(0, 2)
        val fail = java.util.concurrent.atomic.AtomicBoolean(true)
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                val physical = source.connection
                return java.lang.reflect.Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
                    if (method.name == "commit" && fail.compareAndSet(true, false)) throw SQLException("injected read completion failure", "08006")
                    try { method.invoke(physical, *(args ?: emptyArray())) }
                    catch (error: java.lang.reflect.InvocationTargetException) { throw error.cause!! }
                } as Connection
            }
        }
        PartitionPoller(ds, topic, mapOf(0 to 0L)).use { poller ->
            assertThrows(SQLException::class.java) { poller.poll(ReadLimits(1)) }
            val replay = poller.poll(ReadLimits(1))
            assertEquals(0L, replay.records.single().offset)
            assertEquals(mapOf(0 to 1L), replay.nextOffsets)
        }
    }

    @Test
    fun `public consumption publishing rotation and reclamation preserve acknowledged continuity`() {
        val ack = java.util.concurrent.Semaphore(0)
        val count = java.util.concurrent.atomic.AtomicInteger()
        val consumer = consumer("pipeline")
        Executors.newSingleThreadExecutor().use { workers ->
            val reading = workers.submit {
                val seen = Array(3) { ArrayList<Long>() }
                while (count.get() < 600) {
                    val batch = consumer.poll(maxRecords = 17, wait = Duration.ofMillis(100))
                    for (record in batch.records) seen[record.partition].add(record.offset)
                    consumer.commit(batch)
                    count.addAndGet(batch.records.size)
                    ack.release(batch.records.size)
                }
                for (partition in seen) assertEquals((0L until 200L).toList(), partition)
            }
            try {
                for (window in 1L..5L) {
                    Publisher(source, topic).publish(List(120) { PublishRecord(byteArrayOf(window.toByte()), partition = it % 3) })
                    rotate(window)
                    assertTrue(ack.tryAcquire(120, 10, TimeUnit.SECONDS))
                    expire()
                    assertTrue(Retention.reclaim(source, topic))
                }
                reading.get(10, TimeUnit.SECONDS)
            } finally { consumer.close() }
        }
        assertEquals(listOf(200L, 200L, 200L), floors())
        assertEquals(listOf("200", "200", "200"), database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
    }

    @Test
    fun `exhausted partition ends remain valid replay floors without arithmetic overflow`() {
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=${Long.MAX_VALUE - 1} WHERE topic_id=${topic.id} AND partition_id=0")
        assertEquals(Long.MAX_VALUE - 1, publish(0, 1).single().offset)
        rotate(1)
        expire()
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(listOf(Long.MAX_VALUE, 0L, 0L), floors())
        val positions = initialize(group("exhausted", InitialOffset.EARLIEST))
        assertEquals(Long.MAX_VALUE, positions.getValue(0))
        PartitionReader(source, topic).use { reader ->
            assertThrows(RetentionGapException::class.java) { reader.read(0, Long.MAX_VALUE - 1) }
            assertEquals(Long.MAX_VALUE, reader.read(0, Long.MAX_VALUE).nextOffset)
        }
    }

    @Test
    fun `eligibility examines metadata and floor validation uses its partition primary key`() {
        val bulk = transaction { Jpgmq.createTopic(it, TopicConfig("plan", 1000, retention = Duration.ofHours(1))) }
        transaction { StorageWindows.provision(it, bulk, 1) }
        transaction { StorageWindows.activate(it, bulk, 1) }
        database.execute("ANALYZE jpgmq.replay_floors; ANALYZE jpgmq.storage_windows")
        source.connection.use { connection ->
            connection.autoCommit = false
            val floors = query(connection, "EXPLAIN (ANALYZE, BUFFERS) SELECT topic_id,partition_id,next_offset,current_setting('transaction_isolation') FROM jpgmq.replay_floors WHERE topic_id=${bulk.id} AND partition_id=42 ORDER BY partition_id FOR SHARE").joinToString("\n")
            assertTrue(floors.contains("replay_floors_pkey"), floors)
            val eligible = query(connection, """
                EXPLAIN (ANALYZE, BUFFERS) SELECT window_id,state,
                  extract(epoch FROM (clock_timestamp()-sealed_at))*1000 >= 3600000 AS expired
                FROM jpgmq.storage_windows WHERE topic_id=${bulk.id} AND state IN ('sealed','reclaiming') AND window_id=(
                  SELECT window_id FROM jpgmq.storage_windows WHERE topic_id=${bulk.id} AND state IN ('sealed','reclaiming') ORDER BY window_id LIMIT 1
                ) FOR UPDATE SKIP LOCKED
            """.trimIndent()).joinToString("\n")
            assertFalse(eligible.contains("topic_${bulk.id}_w"), eligible)
            java.nio.file.Files.createDirectories(java.nio.file.Path.of("build/retention"))
            java.nio.file.Files.writeString(java.nio.file.Path.of("build/retention/plans.txt"), "Floor validation (1000 logical partitions):\n$floors\n\nEligibility (three metadata rows):\n$eligible\n")
            connection.rollback()
        }
    }

    private fun consumer(name: String): Consumer = Consumer(source, topic, GroupConfig(name, InitialOffset.EARLIEST)).also(consumers::add)
    private fun publish(partition: Int, count: Int) = Publisher(source, topic).publish(List(count) { PublishRecord(byteArrayOf(1), partition = partition) })
    private fun rotate(window: Long) {
        transaction { StorageWindows.provision(it, topic, window) }
        transaction { StorageWindows.activate(it, topic, window) }
    }
    private fun expire(window: Long? = null, target: Topic = topic) = database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${target.id} AND state='sealed' ${if (window == null) "" else "AND window_id=$window"}")
    private fun floors() = database.query("SELECT next_offset FROM jpgmq.replay_floors WHERE topic_id=${topic.id} ORDER BY partition_id").map(String::toLong)
    private fun states() = database.query("SELECT window_id || ':' || state FROM jpgmq.storage_windows WHERE topic_id=${topic.id} ORDER BY window_id")
    private fun exists(window: Long) = database.query("SELECT to_regclass('jpgmq.topic_${topic.id}_w$window') IS NOT NULL").single() == "t"
    private fun pending() = database.query("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass AND inhdetachpending").single() != "0"
    private fun group(name: String, initial: InitialOffset): Pair<ConsumerGroup, GroupMember> = transaction { connection ->
        val group = ConsumerGroups.create(connection, topic, GroupConfig(name, initial))
        group to ConsumerGroups.join(connection, group)
    }
    private fun tokens(membership: Pair<ConsumerGroup, GroupMember>): Map<Int, Long> = transaction { connection ->
        ConsumerGroups.assignments(connection, membership.first).filter { it.memberId == membership.second.id }.associate { it.partition to it.generation }
    }
    private fun initialize(membership: Pair<ConsumerGroup, GroupMember>) = transaction { GroupProgress.initialize(it, membership.second, tokens(membership)) }
    private fun <T> transaction(ds: DataSource = source, action: (Connection) -> T): T = ds.connection.use { connection ->
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } }
        catch (error: Throwable) { try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }; throw error }
    }
    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { sql(this, "SET application_name='$name'") }
    }
    private fun sql(connection: Connection, sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection, sql: String) = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> buildList { while (rows.next()) add(rows.getString(1)) } }
    }
    private fun pid(connection: Connection) = query(connection, "SELECT pg_backend_pid()").single().toInt()
    private fun awaitBlocked(name: String, blocker: Int) = awaitCondition("$name did not block on $blocker") {
        database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single() != "0"
    }
    private fun awaitCondition(message: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) { if (condition()) return; Thread.yield() }
        fail<Unit>(message)
    }
}
