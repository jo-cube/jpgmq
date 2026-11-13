package io.github.jocube.jpgmq

import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource

class OffsetResetIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private lateinit var group: ConsumerGroup
    private val consumers = mutableListOf<Consumer>()

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("events", 3, retention = Duration.ofHours(1))) }
        group = transaction { ConsumerGroups.create(it, topic, GroupConfig("workers", InitialOffset.EARLIEST)) }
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
    fun `reset initializes only requested partitions without changing group configuration`() {
        publish(0, 5)
        publish(1, 3)
        publish(2, 2)
        assertEquals(emptyMap<Int, Long>(), positions())
        assertEquals(mapOf(0 to 0L), reset(setOf(0), InitialOffset.EARLIEST))
        assertEquals(mapOf(2 to 2L), reset(setOf(2), InitialOffset.LATEST))
        assertEquals(mapOf(0 to 0L, 2 to 2L), positions())
        assertEquals(listOf("EARLIEST"), database.query("SELECT initial_offset FROM jpgmq.consumer_groups WHERE id=${group.id}"))
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_members"))
        val member = join()
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 2L), initialize(member))
    }

    @Test
    fun `selected progress moves forward and backward and restart resumes explicit targets`() {
        publish(0, 5)
        publish(1, 3)
        publish(2, 4)
        val consumer = consumer()
        val batch = consumer.poll(maxRecords = 2, wait = Duration.ZERO)
        consumer.commit(batch)
        consumer.close()
        val before = assignmentRows()
        val untouched = before[1]
        assertEquals(mapOf(0 to 5L, 2 to 4L), reset(hashSetOf(2, 0), InitialOffset.LATEST))
        assertEquals(untouched, assignmentRows()[1])
        assertEquals(mapOf(0 to 0L), reset(setOf(0), InitialOffset.EARLIEST))
        val replacement = consumer()
        val replay = replacement.poll(wait = Duration.ZERO)
        assertEquals((0L..4L).toList(), replay.records.filter { it.partition == 0 }.map { it.offset })
        assertEquals((0L..2L).toList(), replay.records.filter { it.partition == 1 }.map { it.offset })
        assertTrue(replay.records.none { it.partition == 2 })
        replacement.commit(replay)
        assertEquals(mapOf(0 to 5L, 1 to 3L, 2 to 4L), positions())
    }

    @Test
    fun `a live owner rejects an entire mixed reset without modifying progress or generations`() {
        publish(0, 2)
        publish(1, 3)
        val first = join()
        initialize(first)
        val second = join()
        val firstParts = tokens(first).keys
        val secondParts = tokens(second).keys
        expire(first)
        val before = assignmentRows()
        val selected = setOf(firstParts.first(), secondParts.first())
        val error = assertThrows(IllegalStateException::class.java) { reset(selected, InitialOffset.LATEST) }
        assertTrue(error.message!!.contains("active owners"))
        assertEquals(before, assignmentRows())
        val expiredPartition = firstParts.first()
        val reset = reset(setOf(expiredPartition), InitialOffset.LATEST)
        assertEquals(setOf(expiredPartition), reset.keys)
        for (partition in (0..2).filter { it != expiredPartition }) assertEquals(before[partition], assignmentRows()[partition])
        assertNotNull(transaction { ConsumerGroups.heartbeat(it, second) })
        assertEquals(0, transaction { GroupProgress.commit(it, second, tokens(second).mapValues { OffsetCommit(it.value, positions().getValue(it.key)) }) })
    }

    @Test
    fun `expired selected owners are fenced without reconciling unrelated assignments`() {
        publish(0, 3)
        publish(1, 2)
        val member = join()
        val expected = tokens(member)
        initialize(member)
        expire(member)
        val before = assignmentRows()
        assertEquals(mapOf(0 to 3L), reset(setOf(0), InitialOffset.LATEST))
        val after = assignmentRows()
        assertEquals(before[1], after[1])
        assertEquals(before[2], after[2])
        assertEquals(listOf("${expected.getValue(0) + 1}:true"), database.query("SELECT generation || ':' || (member_id IS NULL) FROM jpgmq.group_assignments WHERE group_id=${group.id} AND partition_id=0"))
        assertNull(transaction { ConsumerGroups.heartbeat(it, member) })
        assertThrows(StaleOwnershipException::class.java) { commit(member, expected, mapOf(0 to 1L)) }
        val generations = database.query("SELECT generation FROM jpgmq.group_assignments ORDER BY partition_id")
        reset(setOf(0), InitialOffset.EARLIEST)
        assertEquals(generations, database.query("SELECT generation FROM jpgmq.group_assignments ORDER BY partition_id"))
        reset(setOf(0), InitialOffset.LATEST)
        val replacement = join()
        assertEquals(mapOf(0 to 3L, 1 to 0L, 2 to 0L), initialize(replacement))
        assertThrows(StaleOwnershipException::class.java) { commit(member, expected, mapOf(0 to 2L)) }
    }

    @Test
    fun `an outstanding public batch cannot overwrite a reset after membership expiry`() {
        publish(0, 4)
        val consumer = consumer()
        val batch = consumer.poll(maxRecords = 1, wait = Duration.ZERO)
        val old = GroupMember(group.id, consumer.memberId)
        val expected = tokens(old)
        expire(old)
        assertEquals(mapOf(0 to 4L), reset(setOf(0), InitialOffset.LATEST))
        assertThrows(OwnershipLostException::class.java) { consumer.commit(batch) }
        assertEquals(4L, positions().getValue(0))
        assertThrows(StaleOwnershipException::class.java) { commit(old, expected, mapOf(0 to 1L)) }
        consumer.close()
        val replacement = consumer()
        assertTrue(replacement.poll(wait = Duration.ZERO).records.isEmpty())
        publish(0, 1)
        val next = replacement.poll(wait = Duration.ZERO)
        assertEquals(4L, next.records.single().offset)
        replacement.commit(next)
    }

    @ParameterizedTest
    @EnumSource(InitialOffset::class)
    fun `retention gap exposes recovery context and explicit reset followed by restart works`(target: InitialOffset) {
        val failed = consumer()
        assertTrue(failed.poll(wait = Duration.ZERO).records.isEmpty())
        publish(0, 2)
        rotate()
        publish(0, 2)
        reclaim()
        val gap = assertThrows(RetentionGapException::class.java) { failed.poll(wait = Duration.ZERO) }
        assertEquals(topic.id, gap.topicId)
        assertEquals("workers", gap.group)
        assertEquals(0, gap.partition)
        assertEquals(0L, gap.nextOffset)
        assertEquals(0L, gap.committedOffset)
        assertEquals(2L, gap.replayFloor)
        assertSame(gap, failed.failure)
        assertTrue(gap.message!!.contains("workers"))
        assertThrows(ConsumerFailedException::class.java) { failed.close() }
        val result = reset(setOf(gap.partition), target)
        assertEquals(mapOf(0 to if (target == InitialOffset.EARLIEST) 2L else 4L), result)
        val replacement = consumer()
        val batch = replacement.poll(wait = Duration.ZERO)
        assertEquals(if (target == InitialOffset.EARLIEST) listOf(2L, 3L) else emptyList<Long>(), batch.records.map { it.offset })
        replacement.commit(batch)
        publish(0, 1)
        val subsequent = replacement.poll(wait = Duration.ZERO)
        assertEquals(4L, subsequent.records.single().offset)
        replacement.commit(subsequent)
    }

    @Test
    fun `commit gap reports durable starting position rather than the delivered boundary`() {
        publish(0, 2)
        val consumer = consumer()
        val batch = consumer.poll(wait = Duration.ZERO)
        assertEquals(2L, batch.nextOffsets.getValue(0))
        rotate()
        publish(0, 1)
        reclaim()
        val gap = assertThrows(RetentionGapException::class.java) { consumer.commit(batch) }
        assertEquals("workers", gap.group)
        assertEquals(0L, gap.committedOffset)
        assertEquals(2L, gap.replayFloor)
        assertEquals(0L, positions().getValue(0))
        assertThrows(ConsumerFailedException::class.java) { consumer.close() }
        reset(setOf(0), InitialOffset.EARLIEST)
        val replay = consumer().poll(wait = Duration.ZERO)
        assertEquals(2L, replay.records.single().offset)
        PartitionReader(source, topic).use { reader ->
            val standalone = assertThrows(RetentionGapException::class.java) { reader.read(0, 0) }
            assertNull(standalone.group)
            assertNull(standalone.committedOffset)
        }
    }

    @Test
    fun `reset and earlier fenced commit serialize and the former owner cannot overwrite reset`() {
        publish(0, 4)
        val member = join()
        val expected = tokens(member)
        initialize(member)
        source.connection.use { committing ->
            committing.autoCommit = false
            GroupProgress.commit(committing, member, mapOf(0 to OffsetCommit(expected.getValue(0), 2)))
            Executors.newSingleThreadExecutor().use { workers ->
                val resetting = workers.submit<Map<Int, Long>> { transaction(named("commit-before-reset")) { Jpgmq.resetOffsets(it, "workers", setOf(0), InitialOffset.EARLIEST) } }
                try {
                    awaitBlocked("commit-before-reset", pid(committing))
                    expire(member)
                    committing.commit()
                    assertEquals(mapOf(0 to 0L), resetting.get(10, TimeUnit.SECONDS))
                } finally { committing.rollback() }
            }
        }
        assertThrows(StaleOwnershipException::class.java) { commit(member, expected, mapOf(0 to 4L)) }
        assertEquals(0L, positions().getValue(0))
    }

    @Test
    fun `a commit queued behind reset observes revoked ownership rather than overwriting reset`() {
        publish(0, 4)
        val member = join()
        val expected = tokens(member)
        initialize(member)
        expire(member)
        source.connection.use { resetting ->
            resetting.autoCommit = false
            assertEquals(mapOf(0 to 4L), Jpgmq.resetOffsets(resetting, "workers", setOf(0), InitialOffset.LATEST))
            Executors.newSingleThreadExecutor().use { workers ->
                val committing = workers.submit<Int> { transaction(named("reset-before-commit")) { GroupProgress.commit(it, member, mapOf(0 to OffsetCommit(expected.getValue(0), 1))) } }
                try {
                    awaitBlocked("reset-before-commit", pid(resetting))
                    resetting.commit()
                    assertInstanceOf(StaleOwnershipException::class.java, assertThrows(ExecutionException::class.java) { committing.get(10, TimeUnit.SECONDS) }.cause)
                } finally { resetting.rollback() }
            }
        }
        assertEquals(4L, positions().getValue(0))
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `ordered concurrent resets return consistent snapshots and last successful transaction wins`(latestFirst: Boolean) {
        publish(0, 3)
        publish(1, 2)
        val firstTarget = if (latestFirst) InitialOffset.LATEST else InitialOffset.EARLIEST
        val nextTarget = if (latestFirst) InitialOffset.EARLIEST else InitialOffset.LATEST
        source.connection.use { first ->
            first.autoCommit = false
            Jpgmq.resetOffsets(first, "workers", hashSetOf(1, 0), firstTarget)
            Executors.newSingleThreadExecutor().use { workers ->
                val second = workers.submit<Map<Int, Long>> { transaction(named("waiting-reset")) { Jpgmq.resetOffsets(it, "workers", hashSetOf(0, 1), nextTarget) } }
                try {
                    awaitBlocked("waiting-reset", pid(first))
                    publish(0, 2)
                    publish(1, 1)
                    first.commit()
                    val wanted = if (nextTarget == InitialOffset.LATEST) mapOf(0 to 5L, 1 to 3L) else mapOf(0 to 0L, 1 to 0L)
                    assertEquals(wanted, second.get(10, TimeUnit.SECONDS))
                    assertEquals(wanted, positions())
                } finally { first.rollback() }
            }
        }
    }

    @Test
    fun `simultaneous matching resets preserve selected positions and unselected nulls`() {
        publish(0, 5)
        publish(2, 3)
        val barrier = CyclicBarrier(6)
        Executors.newFixedThreadPool(6).use { workers ->
            val results = List(6) { workers.submit(Callable {
                barrier.await(10, TimeUnit.SECONDS)
                reset(hashSetOf(2, 0), InitialOffset.LATEST)
            }) }.map { it.get(15, TimeUnit.SECONDS) }
            assertTrue(results.all { it == mapOf(0 to 5L, 2 to 3L) })
        }
        assertEquals(mapOf(0 to 5L, 2 to 3L), positions())
        assertEquals(listOf("0", "0", "0"), database.query("SELECT generation FROM jpgmq.group_assignments ORDER BY partition_id"))
    }

    @Test
    fun `a joining consumer waits for reset then resumes its persisted snapshot without skipping new publications`() {
        publish(0, 3)
        source.connection.use { first ->
            first.autoCommit = false
            Jpgmq.resetOffsets(first, "workers", setOf(0), InitialOffset.LATEST)
            Executors.newSingleThreadExecutor().use { workers ->
                val joining = workers.submit<Consumer> { Consumer(named("joining-after-reset"), topic, group.config) }
                var replacement: Consumer? = null
                try {
                    awaitBlocked("joining-after-reset", pid(first))
                    publish(0, 2)
                    first.commit()
                    replacement = joining.get(10, TimeUnit.SECONDS)
                    val batch = replacement.poll(wait = Duration.ZERO)
                    assertEquals(listOf(3L, 4L), batch.records.map { it.offset })
                    replacement.commit(batch)
                } finally { first.rollback(); replacement?.close() }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `heartbeat lock waits use a fresh lease decision without reviving expired ownership`(expired: Boolean) {
        val member = join()
        initialize(member)
        source.connection.use { heartbeat ->
            heartbeat.autoCommit = false
            assertNotNull(ConsumerGroups.heartbeat(heartbeat, member))
            if (expired) sql(heartbeat, "UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second' WHERE group_id=${group.id} AND member_id='${member.id}'")
            Executors.newSingleThreadExecutor().use { workers ->
                val resetting = workers.submit<Map<Int, Long>> { transaction(named("heartbeat-reset")) { Jpgmq.resetOffsets(it, "workers", setOf(0), InitialOffset.EARLIEST) } }
                try {
                    awaitBlocked("heartbeat-reset", pid(heartbeat))
                    heartbeat.commit()
                    if (expired) {
                        assertEquals(mapOf(0 to 0L), resetting.get(10, TimeUnit.SECONDS))
                        assertNull(transaction { ConsumerGroups.heartbeat(it, member) })
                    } else {
                        assertInstanceOf(IllegalStateException::class.java, assertThrows(ExecutionException::class.java) { resetting.get(10, TimeUnit.SECONDS) }.cause)
                        assertEquals(setOf(member.id.toString()), database.query("SELECT member_id::text FROM jpgmq.group_assignments").toSet())
                    }
                } finally { heartbeat.rollback() }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `reset and floor advancement serialize without an inconsistent validity snapshot`(floorFirst: Boolean) {
        publish(0, 2)
        rotate()
        publish(0, 1)
        expireWindow()
        source.connection.use { first ->
            first.autoCommit = false
            Executors.newSingleThreadExecutor().use { workers ->
                try {
                    if (floorFirst) {
                        Retention.publishFloor(first, topic)
                        val resetting = workers.submit<Map<Int, Long>> { transaction(named("floor-before-reset")) { Jpgmq.resetOffsets(it, "workers", setOf(0), InitialOffset.EARLIEST) } }
                        awaitBlocked("floor-before-reset", pid(first))
                        first.commit()
                        assertEquals(mapOf(0 to 2L), resetting.get(10, TimeUnit.SECONDS))
                        assertEquals(2L, positions().getValue(0))
                    } else {
                        assertEquals(mapOf(0 to 0L), Jpgmq.resetOffsets(first, "workers", setOf(0), InitialOffset.EARLIEST))
                        val retention = workers.submit<Long?> { transaction(named("reset-before-floor")) { Retention.publishFloor(it, topic) } }
                        awaitBlocked("reset-before-floor", pid(first))
                        first.commit()
                        assertEquals(0L, retention.get(10, TimeUnit.SECONDS))
                        assertEquals(0L, positions().getValue(0)) // Explicit reset does not pin history after commit.
                        val lost = consumer()
                        assertThrows(RetentionGapException::class.java) { lost.poll(wait = Duration.ZERO) }
                    }
                } finally { first.rollback() }
            }
        }
        assertTrue(Retention.reclaim(source, topic))
    }

    @Test
    fun `latest reset excludes pending producer offsets without blocking publishing and replays them after commit`() {
        publish(0, 2)
        source.connection.use { pending ->
            pending.autoCommit = false
            sql(pending, "SELECT active_window FROM jpgmq.topics WHERE id=${topic.id} FOR SHARE")
            val range = Jpgmq.reserveOffsets(pending, mapOf(TopicPartition(topic.id, 0) to 2)).values.single()
            sql(pending, "INSERT INTO jpgmq.topic_${topic.id}(window_id,partition_id,record_offset,value) VALUES(0,0,${range.first},decode('01','hex')),(0,0,${range.last},decode('02','hex'))")
            assertEquals(mapOf(0 to 2L), reset(setOf(0), InitialOffset.LATEST))
            pending.commit()
        }
        val consumer = consumer()
        val batch = consumer.poll(wait = Duration.ZERO)
        assertEquals(listOf(2L, 3L), batch.records.map { it.offset })
        consumer.commit(batch)
    }

    @Test
    fun `rollback and savepoint rollback preserve caller connection writes and transaction settings`() {
        publish(0, 3)
        reset(setOf(0), InitialOffset.EARLIEST)
        database.execute("CREATE TABLE public.caller_work (id integer PRIMARY KEY)")
        source.connection.use { connection ->
            connection.autoCommit = false
            sql(connection, "INSERT INTO public.caller_work VALUES (1)")
            sql(connection, "SET LOCAL transaction_timeout='2min'")
            val savepoint = connection.setSavepoint()
            assertEquals(mapOf(0 to 3L, 1 to 0L), Jpgmq.resetOffsets(connection, "workers", setOf(0, 1), InitialOffset.LATEST))
            assertEquals(mapOf(0 to 0L), positions())
            assertEquals("2min", query(connection, "SHOW transaction_timeout").single())
            assertFalse(connection.isClosed)
            assertFalse(connection.autoCommit)
            connection.rollback(savepoint)
            connection.commit()
            assertFalse(connection.isClosed)
        }
        assertEquals(mapOf(0 to 0L), positions())
        assertEquals(listOf("1"), database.query("SELECT id FROM public.caller_work"))
        source.connection.use { connection ->
            connection.autoCommit = false
            assertEquals("0", query(connection, "SHOW transaction_timeout").single())
            Jpgmq.resetOffsets(connection, "workers", setOf(0), InitialOffset.LATEST)
            assertEquals("30s", query(connection, "SHOW transaction_timeout").single())
            connection.rollback()
            assertEquals("0", query(connection, "SHOW transaction_timeout").single())
        }
        assertEquals(mapOf(0 to 0L), positions())
    }

    @Test
    fun `SQL failure rolls back every selected progress update and expired owner fence`() {
        publish(0, 4)
        publish(1, 3)
        val member = join()
        initialize(member)
        expire(member)
        val before = assignmentRows()
        database.execute("""
            CREATE FUNCTION jpgmq.reject_reset() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN IF NEW.partition_id=1 THEN RAISE EXCEPTION 'injected reset rejection' USING ERRCODE='23514'; END IF; RETURN NEW; END ${'$'}${'$'};
            CREATE TRIGGER reject_reset BEFORE UPDATE ON jpgmq.group_assignments FOR EACH ROW EXECUTE FUNCTION jpgmq.reject_reset()
        """.trimIndent())
        assertEquals("23514", assertThrows(SQLException::class.java) { reset(setOf(0, 1), InitialOffset.LATEST) }.sqlState)
        assertEquals(before, assignmentRows())
        database.execute("DROP TRIGGER reject_reset ON jpgmq.group_assignments; DROP FUNCTION jpgmq.reject_reset()")
        assertEquals(mapOf(0 to 4L, 1 to 3L), reset(setOf(0, 1), InitialOffset.LATEST))
    }

    @Test
    fun `backend loss before caller commit restores progress and permits a new reset transaction`() {
        publish(0, 3)
        reset(setOf(0), InitialOffset.EARLIEST)
        val before = assignmentRows()
        source.connection.use { connection ->
            connection.autoCommit = false
            Jpgmq.resetOffsets(connection, "workers", setOf(0), InitialOffset.LATEST)
            database.execute("SELECT pg_terminate_backend(${pid(connection)})")
            assertThrows(SQLException::class.java) { connection.commit() }
        }
        assertEquals(before, assignmentRows())
        assertEquals(mapOf(0 to 3L), reset(setOf(0), InitialOffset.LATEST))
    }

    @Test
    fun `reset failure for invalid requests does not change any group state`() {
        val before = assignmentRows()
        for ((name, parts) in listOf("missing" to setOf(0), "" to setOf(0), "workers" to emptySet(), "workers" to setOf(-1), "workers" to setOf(0, 3), "workers' OR '1'='1" to setOf(0))) {
            assertThrows(IllegalArgumentException::class.java) { transaction { Jpgmq.resetOffsets(it, name, parts, InitialOffset.LATEST) } }
        }
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { Jpgmq.resetOffsets(connection, "workers", setOf(0), InitialOffset.LATEST) }
            connection.autoCommit = false
            for (isolation in listOf(Connection.TRANSACTION_REPEATABLE_READ, Connection.TRANSACTION_SERIALIZABLE)) {
                connection.transactionIsolation = isolation
                assertThrows(IllegalArgumentException::class.java) { Jpgmq.resetOffsets(connection, "workers", setOf(0), InitialOffset.LATEST) }
                connection.rollback()
            }
        }
        assertEquals(before, assignmentRows())
    }

    @Test
    fun `generation exhaustion aborts a multi partition reset but unowned generations need no increment`() {
        val member = join()
        initialize(member)
        expire(member)
        database.execute("UPDATE jpgmq.group_assignments SET generation=${Long.MAX_VALUE} WHERE group_id=${group.id} AND partition_id=1")
        val before = assignmentRows()
        assertEquals("22003", assertThrows(SQLException::class.java) { reset(setOf(0, 1), InitialOffset.LATEST) }.sqlState)
        assertEquals(before, assignmentRows())
        database.execute("UPDATE jpgmq.group_assignments SET member_id=NULL WHERE group_id=${group.id} AND partition_id=1")
        assertEquals(mapOf(1 to 0L), reset(setOf(1), InitialOffset.EARLIEST))
        assertEquals(listOf(Long.MAX_VALUE.toString()), database.query("SELECT generation FROM jpgmq.group_assignments WHERE group_id=${group.id} AND partition_id=1"))
    }

    @Test
    fun `reset operations stay independent across groups and scale with a bounded SQL count`() {
        val other = transaction { ConsumerGroups.create(it, topic, GroupConfig("other", InitialOffset.EARLIEST)) }
        val member = transaction { ConsumerGroups.join(it, other) }
        val otherTokens = tokens(member, other)
        transaction { GroupProgress.initialize(it, member, otherTokens) }
        publish(0, 2)
        source.connection.use { resetting ->
            resetting.autoCommit = false
            Jpgmq.resetOffsets(resetting, "workers", setOf(0), InitialOffset.LATEST)
            assertEquals(1, transaction { GroupProgress.commit(it, member, mapOf(0 to OffsetCommit(otherTokens.getValue(0), 1))) })
            assertNotNull(transaction { ConsumerGroups.heartbeat(it, member) })
            resetting.commit()
        }
        assertEquals(listOf("1"), database.query("SELECT next_offset FROM jpgmq.group_assignments WHERE group_id=${other.id} AND partition_id=0"))
        val bulk = transaction { Jpgmq.createTopic(it, TopicConfig("bulk", 1000)) }
        transaction { ConsumerGroups.create(it, bulk, GroupConfig("bulk")) }
        Publisher(source, bulk).publish(List(1000) { PublishRecord(byteArrayOf(1), partition = it) })
        val calls = AtomicInteger()
        transaction { physical ->
            val measured = proxy(physical) { connection, method, args ->
                val result = invoke(connection, method, args)
                if (result is PreparedStatement) proxy(result) { statement, operation, parameters ->
                    if (operation.name in listOf("executeQuery", "executeUpdate")) calls.incrementAndGet()
                    invoke(statement, operation, parameters)
                } else result
            }
            val result = Jpgmq.resetOffsets(measured, "bulk", (999 downTo 0).toSet(), InitialOffset.LATEST)
            assertEquals(1000, result.size)
            assertTrue(result.values.all { it == 1L })
        }
        assertEquals(7, calls.get())
    }

    private fun consumer(): Consumer = Consumer(source, topic, group.config).also(consumers::add)
    private fun publish(partition: Int, count: Int) = Publisher(source, topic).publish(List(count) { PublishRecord(byteArrayOf(1), partition = partition) })
    private fun reset(partitions: Set<Int>, target: InitialOffset) = transaction { Jpgmq.resetOffsets(it, "workers", partitions, target) }
    private fun join() = transaction { ConsumerGroups.join(it, group) }
    private fun tokens(member: GroupMember, definition: ConsumerGroup = group) = transaction {
        ConsumerGroups.assignments(it, definition).filter { it.memberId == member.id }.associate { it.partition to it.generation }
    }
    private fun initialize(member: GroupMember) = transaction { GroupProgress.initialize(it, member, tokens(member)) }
    private fun commit(member: GroupMember, expected: Map<Int, Long>, offsets: Map<Int, Long>) = transaction {
        GroupProgress.commit(it, member, offsets.mapValues { entry -> OffsetCommit(expected.getValue(entry.key), entry.value) })
    }
    private fun expire(member: GroupMember) = database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second' WHERE group_id=${member.groupId} AND member_id='${member.id}'")
    private fun rotate() {
        transaction { StorageWindows.provision(it, topic, 1) }
        transaction { StorageWindows.activate(it, topic, 1) }
    }
    private fun expireWindow() = database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='sealed'")
    private fun reclaim() { expireWindow(); assertTrue(Retention.reclaim(source, topic)) }
    private fun positions(): Map<Int, Long> = transaction { GroupProgress.read(it, group, setOf(0, 1, 2)) }
    private fun assignmentRows(): Map<Int, String> = database.query("SELECT partition_id || ':' || coalesce(member_id::text,'-') || ':' || generation || ':' || coalesce(next_offset::text,'null') || ':' || xmin::text FROM jpgmq.group_assignments WHERE group_id=${group.id} ORDER BY partition_id")
        .associate { it.substringBefore(':').toInt() to it }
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
    private fun awaitBlocked(name: String, blocker: Int) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single() != "0") return
            Thread.yield()
        }
        fail<Unit>("$name did not block behind $blocker")
    }
    private inline fun <reified T> proxy(target: T, crossinline handler: (T, java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(target, method, args) } as T
    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try { method.invoke(target, *(args ?: emptyArray())) }
        catch (error: InvocationTargetException) { throw error.cause!! }
}
