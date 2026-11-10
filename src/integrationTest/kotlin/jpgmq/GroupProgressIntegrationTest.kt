package jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.file.Files
import java.nio.file.Path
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

class GroupProgressIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private lateinit var group: ConsumerGroup
    private lateinit var member: GroupMember
    private lateinit var generations: Map<Int, Long>

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("events", 3)) }
        group = transaction { ConsumerGroups.create(it, topic, GroupConfig("workers", InitialOffset.EARLIEST)) }
        member = transaction { ConsumerGroups.join(it, group) }
        generations = tokens(member, group)
    }

    @AfterEach
    fun cleanup() {
        if (::database.isInitialized) database.close()
    }

    @Test
    fun `earliest initialization starts at zero and survives restart publishing and reassignment`() {
        publish(0, 3)
        publish(1, 2)
        assertEquals(emptyMap<Int, Long>(), positions())
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), init())
        assertEquals(2, commit(mapOf(0 to 2L, 1 to 1L)))
        publish(0, 1)
        assertEquals(mapOf(0 to 2L, 1 to 1L, 2 to 0L), init())
        transaction { ConsumerGroups.leave(it, member) }
        val next = transaction { ConsumerGroups.join(it, group) }
        val nextTokens = tokens(next, group)
        assertEquals(mapOf(0 to 2L, 1 to 1L, 2 to 0L), transaction { GroupProgress.initialize(it, next, nextTokens) })
        assertThrows(StaleOwnershipException::class.java) { init() }
        Jpgmq.initialize(source)
        assertEquals(mapOf(0 to 2L, 1 to 1L, 2 to 0L), positions())
    }

    @Test
    fun `latest uses first successful initialization rather than group creation or later ownership`() {
        val latest = newGroup("latest")
        publish(0, 2)
        val m = transaction { ConsumerGroups.join(it, latest) }
        publish(0, 1)
        publish(1, 4)
        val expected = tokens(m, latest)
        assertEquals(mapOf(0 to 3L, 1 to 4L, 2 to 0L), transaction { GroupProgress.initialize(it, m, expected) })
        publish(0, 2)
        transaction { ConsumerGroups.leave(it, m) }
        val replacement = transaction { ConsumerGroups.join(it, latest) }
        assertEquals(mapOf(0 to 3L, 1 to 4L, 2 to 0L), transaction {
            GroupProgress.initialize(it, replacement, tokens(replacement, latest))
        })
    }

    @Test
    fun `partitions initialize separately and inspection omits uninitialized entries`() {
        assertEquals(mapOf(1 to 0L), transaction { GroupProgress.initialize(it, member, mapOf(1 to generations.getValue(1))) })
        assertEquals(mapOf(1 to 0L), positions())
        assertEquals(emptyMap<Int, Long>(), transaction { GroupProgress.read(it, group, setOf(0, 2)) })
        init()
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), positions())
    }

    @Test
    fun `initialization is caller transactional and a rollback permits a later starting snapshot`() {
        val latest = newGroup("rollback-init")
        val m = transaction { ConsumerGroups.join(it, latest) }
        val expected = tokens(m, latest)
        source.connection.use { first ->
            first.autoCommit = false
            assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), GroupProgress.initialize(first, m, expected))
            assertEquals(emptyMap<Int, Long>(), positions(latest))
            assertFalse(first.isClosed)
            first.rollback()
        }
        publish(0, 2)
        assertEquals(mapOf(0 to 2L, 1 to 0L, 2 to 0L), transaction { GroupProgress.initialize(it, m, expected) })
    }

    @Test
    fun `concurrent initialization retains the winning position rather than recalculating it`() {
        initializationRace(rollback = false)
    }

    @Test
    fun `waiting initializer uses a fresh committed end if the earlier initialization rolls back`() {
        initializationRace(rollback = true)
    }

    @Test
    fun `simultaneous initializers all return the same initialized progress`() {
        val latest = newGroup("simultaneous")
        val m = transaction { ConsumerGroups.join(it, latest) }
        val expected = tokens(m, latest)
        publish(0, 2)
        val start = CyclicBarrier(6)
        Executors.newFixedThreadPool(6).use { workers ->
            val results = List(6) { workers.submit(Callable {
                start.await(10, TimeUnit.SECONDS)
                transaction { GroupProgress.initialize(it, m, expected) }
            }) }.map { it.get(15, TimeUnit.SECONDS) }
            assertTrue(results.all { it == mapOf(0 to 2L, 1 to 0L, 2 to 0L) })
        }
    }

    @Test
    fun `pending publication does not advance latest initialization or block it`() {
        val latest = newGroup("pending")
        val m = transaction { ConsumerGroups.join(it, latest) }
        val expected = tokens(m, latest)
        source.connection.use { publishing ->
            publishing.autoCommit = false
            val range = Jpgmq.reserveOffsets(publishing, mapOf(TopicPartition(topic.id, 0) to 2)).values.single()
            publishing.createStatement().use { it.execute("""
                INSERT INTO jpgmq.topic_${topic.id}(window_id,partition_id,record_offset,value)
                VALUES (0,0,${range.first},decode('01','hex')),(0,0,${range.last},decode('02','hex'))
            """.trimIndent()) }
            Executors.newSingleThreadExecutor().use { workers ->
                assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), workers.submit<Map<Int, Long>> {
                    transaction { GroupProgress.initialize(it, m, expected) }
                }.get(5, TimeUnit.SECONDS))
            }
            publishing.commit()
        }
        PartitionReader(source, topic).use { reader ->
            assertEquals(listOf(0L, 1L), reader.read(0, positions(latest).getValue(0)).records.map { it.offset })
        }
    }

    @Test
    fun `publication committed after initialization statement snapshot remains available from its cursor`() {
        val latest = newGroup("snapshot")
        val m = transaction { ConsumerGroups.join(it, latest) }
        val expected = tokens(m, latest)
        publish(0, 1)
        installInitializationGate()
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(61006)") }
            Executors.newSingleThreadExecutor().use { workers ->
                val initializing = workers.submit<Map<Int, Long>> {
                    transaction("snapshot-init") { GroupProgress.initialize(it, m, expected) }
                }
                try {
                    awaitBlocked("snapshot-init", pid(gate))
                    publish(0, 2)
                    gate.commit()
                    assertEquals(1L, initializing.get(10, TimeUnit.SECONDS).getValue(0))
                } finally {
                    gate.rollback()
                }
            }
        }
        PartitionReader(source, topic).use { reader ->
            assertEquals(listOf(1L, 2L), reader.read(0, positions(latest).getValue(0)).records.map { it.offset })
        }
    }

    @Test
    fun `all initialized latest partitions use one statement snapshot during a multi-partition publication`() {
        val latest = newGroup("batch-snapshot")
        val m = transaction { ConsumerGroups.join(it, latest) }
        installInitializationGate()
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(61006)") }
            Executors.newSingleThreadExecutor().use { workers ->
                val initializing = workers.submit<Map<Int, Long>> {
                    transaction("batch-snapshot-init") { GroupProgress.initialize(it, m, tokens(m, latest)) }
                }
                try {
                    awaitBlocked("batch-snapshot-init", pid(gate))
                    Publisher(source, topic).publish(listOf(PublishRecord(null, partition = 0), PublishRecord(null, partition = 1)))
                    gate.commit()
                    assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), initializing.get(10, TimeUnit.SECONDS))
                } finally { gate.rollback() }
            }
        }
    }

    @Test
    fun `commits advance exclusive positions monotonically and repeated requests cause no row updates`() {
        publish(0, 4)
        publish(1, 3)
        init()
        assertEquals(2, commit(mapOf(0 to 2L, 1 to 1L)))
        assertEquals(mapOf(0 to 2L, 1 to 1L, 2 to 0L), positions())
        val version = database.query("SELECT xmin::text FROM jpgmq.group_assignments WHERE group_id=${group.id} ORDER BY partition_id")
        assertEquals(0, commit(mapOf(1 to 1L, 0 to 2L)))
        assertEquals(version, database.query("SELECT xmin::text FROM jpgmq.group_assignments WHERE group_id=${group.id} ORDER BY partition_id"))
        assertEquals(1, commit(mapOf(0 to 2L, 1 to 3L)))
        assertEquals(mapOf(0 to 2L, 1 to 3L, 2 to 0L), init())
        assertEquals(generations, tokens(member, group))
    }

    @Test
    fun `uninitialized negative future backward and malformed requests never change any progress`() {
        publish(0, 3)
        publish(1, 3)
        assertThrows(IllegalStateException::class.java) { commit(mapOf(0 to 1L)) }
        init()
        commit(mapOf(0 to 1L, 1 to 1L))
        val before = positions()
        source.connection.use { connection ->
            connection.autoCommit = false
            assertThrows(IllegalArgumentException::class.java) {
                GroupProgress.commit(connection, member, requests(mapOf(0 to 2L, 1 to 4L)))
            }
            connection.commit() // Even a caller committing after an input error cannot retain a partial batch.
            assertThrows(IllegalArgumentException::class.java) {
                GroupProgress.commit(connection, member, requests(mapOf(0 to 2L, 1 to 0L)))
            }
            connection.commit()
        }
        assertEquals(before, positions())
        assertThrows(IllegalArgumentException::class.java) { OffsetCommit(1, -1) }
        assertThrows(IllegalArgumentException::class.java) { OffsetCommit(0, 1) }
        assertThrows(IllegalArgumentException::class.java) { commit(emptyMap()) }
        assertThrows(IllegalArgumentException::class.java) { transaction { GroupProgress.initialize(it, member, emptyMap()) } }
        assertThrows(IllegalArgumentException::class.java) { transaction { GroupProgress.read(it, group, setOf(-1)) } }
        assertThrows(IllegalArgumentException::class.java) { transaction { GroupProgress.read(it, group, setOf(3)) } }
        assertThrows(StaleOwnershipException::class.java) { transaction { GroupProgress.commit(it, member, mapOf(3 to OffsetCommit(1, 1))) } }
        assertEquals(before, positions())
    }

    @Test
    fun `failed multi-partition initialization requirement does not implicitly initialize a batch`() {
        publish(0, 2)
        publish(1, 2)
        transaction { GroupProgress.initialize(it, member, mapOf(0 to generations.getValue(0))) }
        assertThrows(IllegalStateException::class.java) { commit(mapOf(0 to 1L, 1 to 1L)) }
        assertEquals(mapOf(0 to 0L), positions())
    }

    @Test
    fun `staged multi-partition progress is invisible until commit and rollback restores all partitions`() {
        publish(0, 2)
        publish(1, 2)
        init()
        source.connection.use { connection ->
            connection.autoCommit = false
            assertEquals(2, GroupProgress.commit(connection, member, requests(mapOf(0 to 1L, 1 to 2L))))
            assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), positions())
            assertEquals(mapOf(0 to 1L, 1 to 2L, 2 to 0L), GroupProgress.read(connection, group, setOf(0, 1, 2)))
            assertFalse(connection.autoCommit)
            assertFalse(connection.isClosed)
            connection.rollback()
        }
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), positions())
        assertEquals(2, commit(mapOf(0 to 1L, 1 to 2L)))
    }

    @Test
    fun `same-partition commits serialize and refresh position and end after a lock wait`() {
        publish(0, 1)
        init()
        source.connection.use { first ->
            first.autoCommit = false
            GroupProgress.commit(first, member, requests(mapOf(0 to 1L)))
            Executors.newSingleThreadExecutor().use { workers ->
                val second = workers.submit<Int> { transaction("second-commit") { GroupProgress.commit(it, member, requests(mapOf(0 to 2L))) } }
                try {
                    awaitBlocked("second-commit", pid(first))
                    publish(0, 1)
                    first.commit()
                    assertEquals(1, second.get(10, TimeUnit.SECONDS))
                } finally { first.rollback() }
            }
        }
        assertEquals(2L, positions().getValue(0))
    }

    @Test
    fun `a lower concurrent request is rejected rather than undoing a committed advance`() {
        publish(0, 3)
        init()
        source.connection.use { first ->
            first.autoCommit = false
            GroupProgress.commit(first, member, requests(mapOf(0 to 2L)))
            Executors.newSingleThreadExecutor().use { workers ->
                val second = workers.submit<Int> { transaction("lower-commit") { GroupProgress.commit(it, member, requests(mapOf(0 to 1L))) } }
                try {
                    awaitBlocked("lower-commit", pid(first))
                    first.commit()
                    assertInstanceOf(IllegalArgumentException::class.java, assertThrows(ExecutionException::class.java) {
                        second.get(10, TimeUnit.SECONDS)
                    }.cause)
                } finally { first.rollback() }
            }
        }
        assertEquals(2L, positions().getValue(0))
    }

    @Test
    fun `opposite input orders acquire progress row locks by ascending partition`() {
        publish(0, 2)
        publish(1, 2)
        init()
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.executeQuery("SELECT 1 FROM jpgmq.group_assignments WHERE group_id=${group.id} AND partition_id=0 FOR NO KEY UPDATE").close() }
            Executors.newFixedThreadPool(2).use { workers ->
                val first = workers.submit<Int> { transaction("ordered-one") { GroupProgress.commit(it, member, requests(linkedMapOf(1 to 1L, 0 to 1L))) } }
                try {
                    awaitBlocked("ordered-one", pid(gate))
                    // Waiting on partition 0 must not have locked partition 1 first.
                    transaction { connection ->
                        connection.createStatement().use { it.executeQuery("SELECT 1 FROM jpgmq.group_assignments WHERE group_id=${group.id} AND partition_id=1 FOR NO KEY UPDATE NOWAIT").close() }
                    }
                    val second = workers.submit<Int> { transaction("ordered-two") { GroupProgress.commit(it, member, requests(linkedMapOf(0 to 1L, 1 to 1L))) } }
                    awaitBlocked("ordered-two", pid(gate))
                    gate.commit()
                    assertEquals(listOf(0, 2), listOf(first.get(10, TimeUnit.SECONDS), second.get(10, TimeUnit.SECONDS)).sorted())
                } finally { gate.rollback() }
            }
        }
        assertEquals(mapOf(0 to 1L, 1 to 1L, 2 to 0L), positions())
    }

    @Test
    fun `progress on different partitions and groups remains independent`() {
        publish(0, 2)
        publish(1, 2)
        init()
        val other = newGroup("independent", InitialOffset.EARLIEST)
        val m = transaction { ConsumerGroups.join(it, other) }
        val expected = tokens(m, other)
        transaction { GroupProgress.initialize(it, m, expected) }
        source.connection.use { first ->
            first.autoCommit = false
            GroupProgress.commit(first, member, requests(mapOf(0 to 1L)))
            Executors.newFixedThreadPool(2).use { workers ->
                val partition = workers.submit<Int> { commit(mapOf(1 to 2L)) }
                val otherGroup = workers.submit<Int> { transaction { GroupProgress.commit(it, m, mapOf(0 to OffsetCommit(expected.getValue(0), 2))) } }
                assertEquals(1, partition.get(5, TimeUnit.SECONDS))
                assertEquals(1, otherGroup.get(5, TimeUnit.SECONDS))
                first.rollback()
            }
        }
        assertEquals(0L, positions().getValue(0))
        assertEquals(2L, positions().getValue(1))
        assertEquals(2L, positions(other).getValue(0))
    }

    @Test
    fun `revoked and expired owners cannot initialize commit or repeat an unchanged cursor`() {
        publish(0, 2)
        init()
        val next = transaction { ConsumerGroups.join(it, group) }
        val nextTokens = tokens(next, group)
        val moved = nextTokens.keys.single()
        assertThrows(StaleOwnershipException::class.java) { commit(mapOf(moved to 0L)) }
        assertThrows(StaleOwnershipException::class.java) { init() }
        assertThrows(StaleOwnershipException::class.java) { commit(mapOf(0 to 0L, moved to 0L)) }
        expire(next)
        assertThrows(StaleOwnershipException::class.java) {
            transaction { GroupProgress.commit(it, next, mapOf(moved to OffsetCommit(nextTokens.getValue(moved), 0))) }
        }
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), positions())
    }

    @Test
    fun `new owner resumes progress and previous generation cannot overwrite after ownership returns`() {
        publish(0, 3)
        publish(1, 3)
        publish(2, 3)
        init()
        val next = transaction { ConsumerGroups.join(it, group) }
        val expected = tokens(next, group)
        val moved = expected.keys.single()
        assertEquals(0L, transaction { GroupProgress.initialize(it, next, expected) }.getValue(moved))
        transaction { GroupProgress.commit(it, next, mapOf(moved to OffsetCommit(expected.getValue(moved), 2))) }
        transaction { ConsumerGroups.leave(it, next) }
        assertEquals(2L, positions().getValue(moved))
        assertThrows(StaleOwnershipException::class.java) { commit(mapOf(moved to 3L)) }
        val current = tokens(member, group)
        assertEquals(1, transaction { GroupProgress.commit(it, member, mapOf(moved to OffsetCommit(current.getValue(moved), 3))) })
    }

    @Test
    fun `progress transaction pins old ownership and reconciliation waits for its commit`() {
        val single = newGroup("pin", InitialOffset.EARLIEST)
        val a = transaction { ConsumerGroups.join(it, single) }
        val expected = tokens(a, single)
        transaction { GroupProgress.initialize(it, a, expected) }
        publish(0, 2)
        source.connection.use { active ->
            active.autoCommit = false
            GroupProgress.commit(active, a, mapOf(0 to OffsetCommit(expected.getValue(0), 1)))
            expire(a)
            Executors.newSingleThreadExecutor().use { workers ->
                val replacing = workers.submit<GroupMember> { transaction("progress-pin") { ConsumerGroups.join(it, single) } }
                try {
                    awaitBlocked("progress-pin", pid(active))
                    active.commit()
                    val b = replacing.get(10, TimeUnit.SECONDS)
                    assertEquals(1L, transaction { GroupProgress.initialize(it, b, tokens(b, single)) }.getValue(0))
                    assertThrows(StaleOwnershipException::class.java) {
                        transaction { GroupProgress.commit(it, a, mapOf(0 to OffsetCommit(expected.getValue(0), 2))) }
                    }
                } finally { active.rollback() }
            }
        }
    }

    @Test
    fun `commit waiting behind reconciliation revalidates ownership after the assignment commits`() {
        publish(0, 2)
        init()
        source.connection.use { rebalance ->
            rebalance.autoCommit = false
            ConsumerGroups.join(rebalance, group)
            Executors.newSingleThreadExecutor().use { workers ->
                val committing = workers.submit<Int> { transaction("rebalance-first") { GroupProgress.commit(it, member, requests(mapOf(0 to 1L, 1 to 1L, 2 to 1L))) } }
                try {
                    awaitBlocked("rebalance-first", pid(rebalance))
                    rebalance.commit()
                    assertInstanceOf(StaleOwnershipException::class.java, assertThrows(ExecutionException::class.java) { committing.get(10, TimeUnit.SECONDS) }.cause)
                } finally { rebalance.rollback() }
            }
        }
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), positions())
    }

    @Test
    fun `paused progress transaction times out and rolls back before expired owner replacement`() {
        val bounded = transaction { ConsumerGroups.create(it, topic, GroupConfig("paused", lease = Duration.ofSeconds(2))) }
        val a = transaction { ConsumerGroups.join(it, bounded) }
        val expected = tokens(a, bounded)
        transaction { GroupProgress.initialize(it, a, expected) }
        publish(0, 2)
        source.connection.use { paused ->
            paused.autoCommit = false
            GroupProgress.commit(paused, a, mapOf(0 to OffsetCommit(expected.getValue(0), 1)))
            Executors.newSingleThreadExecutor().use { workers ->
                val replacing = workers.submit<GroupMember> { transaction("paused-progress") { connection ->
                    connection.createStatement().use { it.execute("SET LOCAL transaction_timeout='10s'") }
                    ConsumerGroups.join(connection, bounded)
                } }
                try {
                    awaitBlocked("paused-progress", pid(paused))
                    val b = replacing.get(10, TimeUnit.SECONDS)
                    assertEquals(0L, transaction { GroupProgress.initialize(it, b, tokens(b, bounded)) }.getValue(0))
                    assertEquals(0L, positions(bounded).getValue(0))
                    assertThrows(SQLException::class.java) { pid(paused) }
                } finally { try { paused.rollback() } catch (_: SQLException) { /* Timed out on server. */ } }
            }
        }
    }

    @Test
    fun `SQL failure and retry preserve atomic progress across the batch`() {
        publish(0, 2)
        publish(1, 2)
        init()
        database.execute("""
            CREATE FUNCTION jpgmq.fail_progress() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN RAISE EXCEPTION 'cancel progress' USING ERRCODE='57014'; END ${'$'}${'$'};
            CREATE TRIGGER fail_progress BEFORE UPDATE OF next_offset ON jpgmq.group_assignments
                FOR EACH ROW WHEN (NEW.partition_id=1) EXECUTE FUNCTION jpgmq.fail_progress()
        """.trimIndent())
        assertEquals("57014", assertThrows(SQLException::class.java) { commit(mapOf(0 to 1L, 1 to 1L)) }.sqlState)
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), positions())
        database.execute("DROP TRIGGER fail_progress ON jpgmq.group_assignments")
        assertEquals(2, commit(mapOf(0 to 1L, 1 to 1L)))
        assertEquals("22012", assertThrows(SQLException::class.java) { transaction { connection ->
            GroupProgress.commit(connection, member, requests(mapOf(0 to 2L, 1 to 2L)))
            connection.createStatement().use { it.execute("SELECT 1/0") }
        } }.sqlState)
        assertEquals(mapOf(0 to 1L, 1 to 1L, 2 to 0L), positions())
        assertEquals(2, commit(mapOf(0 to 2L, 1 to 2L)))
    }

    @Test
    fun `backend loss before commit rolls back progress and a fresh transaction can retry`() {
        publish(0, 2)
        init()
        source.connection.use { lost ->
            lost.autoCommit = false
            GroupProgress.commit(lost, member, requests(mapOf(0 to 1L)))
            database.executeAsAdmin("SELECT pg_terminate_backend(${pid(lost)})")
            assertThrows(SQLException::class.java) { lost.commit() }
        }
        assertEquals(0L, positions().getValue(0))
        assertEquals(1, commit(mapOf(0 to 1L)))
    }

    @Test
    fun `caller commit transport failure can mean committed or rolled back with no automatic retry`() {
        publish(0, 3)
        init()
        for (actuallyCommit in listOf(false, true)) {
            source.connection.use { physical ->
                physical.autoCommit = false
                val commits = AtomicInteger()
                val fault = proxy(physical) { operation, arguments ->
                    if (operation.name == "commit") {
                        commits.incrementAndGet()
                        if (actuallyCommit) physical.commit()
                        throw SQLException("lost commit response", "08006")
                    }
                    invoke(physical, operation, arguments)
                }
                assertEquals(1, GroupProgress.commit(fault, member, requests(mapOf(0 to 1L))))
                assertEquals("08006", assertThrows(SQLException::class.java) { fault.commit() }.sqlState)
                assertEquals(1, commits.get())
            }
            assertEquals(if (actuallyCommit) 1L else 0L, positions().getValue(0))
        }
        assertEquals(0, commit(mapOf(0 to 1L)))
    }

    @Test
    fun `gaps remain valid replay positions and Long MAX is a valid exclusive end`() {
        publish(0, 5)
        database.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE partition_id=0 AND record_offset<4")
        assertEquals(0L, init().getValue(0))
        assertEquals(1, commit(mapOf(0 to 2L)))
        PartitionReader(source, topic).use { assertEquals(4L, it.read(0, positions().getValue(0)).records.single().offset) }
        // Sparse legacy history fixture at the last allocatable offset; counters still match the end.
        database.execute("""
            INSERT INTO jpgmq.topic_${topic.id}(window_id,partition_id,record_offset) VALUES (0,1,${Long.MAX_VALUE - 1});
            UPDATE jpgmq.partition_offsets SET next_offset=${Long.MAX_VALUE} WHERE topic_id=${topic.id} AND partition_id=1
        """.trimIndent())
        assertEquals(1, commit(mapOf(1 to Long.MAX_VALUE)))
        assertEquals(Long.MAX_VALUE, positions().getValue(1))
        PartitionReader(source, topic).use { assertTrue(it.read(1, Long.MAX_VALUE).records.isEmpty()) }
        assertEquals("23514", assertThrows(SQLException::class.java) {
            database.execute("UPDATE jpgmq.group_assignments SET next_offset=-1 WHERE group_id=${group.id}")
        }.sqlState)
    }

    @Test
    fun `auto-commit and stronger isolation are rejected before progress changes`() {
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { GroupProgress.initialize(connection, member, generations) }
            assertThrows(IllegalArgumentException::class.java) { GroupProgress.commit(connection, member, requests(mapOf(0 to 0L))) }
            assertThrows(IllegalArgumentException::class.java) { GroupProgress.read(connection, group, setOf(0)) }
            connection.autoCommit = false
            connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            assertThrows(IllegalArgumentException::class.java) { GroupProgress.initialize(connection, member, generations) }
            connection.rollback()
        }
        assertTrue(positions().isEmpty())
    }

    @Test
    fun `initialization SQL failure rolls back every newly initialized position`() {
        database.execute("""
            CREATE FUNCTION jpgmq.fail_init() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN RAISE EXCEPTION 'fail init' USING ERRCODE='57014'; END ${'$'}${'$'};
            CREATE TRIGGER fail_init BEFORE UPDATE OF next_offset ON jpgmq.group_assignments
                FOR EACH ROW WHEN (NEW.partition_id=1) EXECUTE FUNCTION jpgmq.fail_init()
        """.trimIndent())
        assertEquals("57014", assertThrows(SQLException::class.java) { init() }.sqlState)
        assertTrue(positions().isEmpty())
        database.execute("DROP TRIGGER fail_init ON jpgmq.group_assignments")
        assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), init())
    }

    @Test
    fun `savepoint rollback restores progress initialization timeout settings and acquired locks`() {
        publish(0, 2)
        source.connection.use { connection ->
            connection.autoCommit = false
            val savepoint = connection.setSavepoint()
            GroupProgress.initialize(connection, member, generations)
            GroupProgress.commit(connection, member, requests(mapOf(0 to 1L)))
            connection.rollback(savepoint)
            assertTrue(positions().isEmpty())
            connection.createStatement().use { statement ->
                statement.executeQuery("SHOW transaction_timeout").use { rows ->
                    assertTrue(rows.next())
                    assertEquals("0", rows.getString(1))
                }
            }
            Executors.newSingleThreadExecutor().use { workers ->
                assertEquals(mapOf(0 to 0L, 1 to 0L, 2 to 0L), workers.submit<Map<Int, Long>> { init() }.get(5, TimeUnit.SECONDS))
            }
            connection.rollback()
        }
    }

    @Test
    fun `V5 upgrade leaves existing group partitions uninitialized and retains ownership and records`() {
        TestDatabase().use { legacy ->
            val ds = legacy.dataSource()
            Flyway.configure().dataSource(ds).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("4").load().migrate()
            lateinit var oldTopic: Topic
            lateinit var oldGroup: ConsumerGroup
            lateinit var oldMember: GroupMember
            lateinit var oldTokens: Map<Int, Long>
            ds.connection.use { connection ->
                connection.autoCommit = false
                oldTopic = Jpgmq.createTopic(connection, TopicConfig("old-progress", 2))
                oldGroup = ConsumerGroups.create(connection, oldTopic, GroupConfig("old-progress"))
                oldMember = ConsumerGroups.join(connection, oldGroup)
                oldTokens = ConsumerGroups.assignments(connection, oldGroup).associate { it.partition to it.generation }
                connection.commit()
            }
            Publisher(ds, oldTopic).publish(PublishRecord(byteArrayOf(1), partition = 0))
            Jpgmq.initialize(ds)
            ds.connection.use { connection ->
                connection.autoCommit = false
                assertTrue(GroupProgress.read(connection, oldGroup, setOf(0, 1)).isEmpty())
                assertEquals(oldTokens, ConsumerGroups.assignments(connection, oldGroup).associate { it.partition to it.generation })
                assertEquals(mapOf(0 to 1L, 1 to 0L), GroupProgress.initialize(connection, oldMember, oldTokens))
                connection.commit()
            }
            PartitionReader(ds, oldTopic).use { assertEquals(0L, it.read(0, 0).records.single().offset) }
        }
    }

    @Test
    fun `progress cost is batch oriented and single partition writes use the existing primary key`() {
        val bulkTopic = transaction { Jpgmq.createTopic(it, TopicConfig("progress-cost", 1000)) }
        val bulkGroup = transaction { ConsumerGroups.create(it, bulkTopic, GroupConfig("progress-cost", InitialOffset.EARLIEST)) }
        val m = transaction { ConsumerGroups.join(it, bulkGroup) }
        val expected = tokens(m, bulkGroup)
        Publisher(source, bulkTopic).publish(List(2000) { PublishRecord(ByteArray(32), partition = it % 1000) })
        val report = StringBuilder("PostgreSQL durable-progress diagnostic: 1000 partitions, JDK ${System.getProperty("java.version")}\n")
        fun <T> measure(label: String, block: (Connection) -> T): T = transaction { physical ->
            val calls = AtomicInteger()
            val measured = proxy(physical) { operation, args ->
                val result = invoke(physical, operation, args)
                if (result is PreparedStatement) proxy(result) { method, parameters ->
                    if (method.name in listOf("executeQuery", "executeUpdate", "executeBatch")) calls.incrementAndGet()
                    invoke(result, method, parameters)
                } else result
            }
            val start = System.nanoTime()
            block(measured).also { report.appendLine("$label: ${calls.get()} statements, ${(System.nanoTime() - start) / 1e6} ms excluding commit") }
        }
        measure("initialize 1000") { assertEquals(1000, GroupProgress.initialize(it, m, expected).size) }
        measure("read 1000") { assertEquals(1000, GroupProgress.read(it, bulkGroup, expected.keys).size) }
        val request = expected.mapValues { OffsetCommit(it.value, 1) }
        measure("advance 1000") { assertEquals(1000, GroupProgress.commit(it, m, request)) }
        measure("repeat 1000") { assertEquals(0, GroupProgress.commit(it, m, request)) }
        measure("repeat initialization") { assertEquals(1000, GroupProgress.initialize(it, m, expected).size) }
        measure("advance one") { assertEquals(1, GroupProgress.commit(it, m, mapOf(500 to OffsetCommit(expected.getValue(500), 2)))) }
        source.connection.use { connection ->
            connection.autoCommit = false
            assertTrue(ConsumerGroups.lockOwnership(connection, m, mapOf(501 to expected.getValue(501))))
            connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS) $commitProgressSql").use { statement ->
                val parts = connection.createArrayOf("integer", arrayOf(501))
                try {
                    val offsets = connection.createArrayOf("bigint", arrayOf(2L))
                    try {
                        statement.setArray(1, parts)
                        statement.setArray(2, offsets)
                        statement.setLong(3, bulkGroup.id)
                        statement.executeQuery().use { rows -> while (rows.next()) report.appendLine(rows.getString(1)) }
                    } finally { offsets.free() }
                } finally { parts.free() }
            }
            connection.rollback()
        }
        assertTrue(report.contains("group_assignments_pkey"), report.toString())
        Files.createDirectories(Path.of("build/progress"))
        Files.writeString(Path.of("build/progress/costs.txt"), report)
    }

    private fun initializationRace(rollback: Boolean) {
        val latest = newGroup("race")
        val m = transaction { ConsumerGroups.join(it, latest) }
        val expected = tokens(m, latest)
        publish(0, 1)
        source.connection.use { first ->
            first.autoCommit = false
            assertEquals(1L, GroupProgress.initialize(first, m, expected).getValue(0))
            Executors.newSingleThreadExecutor().use { workers ->
                val second = workers.submit<Map<Int, Long>> { transaction("waiting-init") { GroupProgress.initialize(it, m, expected) } }
                try {
                    awaitBlocked("waiting-init", pid(first))
                    publish(0, 2)
                    if (rollback) first.rollback() else first.commit()
                    assertEquals(if (rollback) 3L else 1L, second.get(10, TimeUnit.SECONDS).getValue(0))
                } finally { first.rollback() }
            }
        }
    }

    private fun installInitializationGate() = database.execute("""
        CREATE FUNCTION jpgmq.gate_progress_init() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
        BEGIN PERFORM pg_advisory_xact_lock(61006); RETURN NEW; END ${'$'}${'$'};
        CREATE TRIGGER gate_progress_init BEFORE UPDATE OF next_offset ON jpgmq.group_assignments
            FOR EACH ROW WHEN (OLD.next_offset IS NULL) EXECUTE FUNCTION jpgmq.gate_progress_init()
    """.trimIndent())

    private fun newGroup(name: String, policy: InitialOffset = InitialOffset.LATEST): ConsumerGroup =
        transaction { ConsumerGroups.create(it, topic, GroupConfig(name, policy)) }
    private fun tokens(m: GroupMember, g: ConsumerGroup): Map<Int, Long> = transaction { connection ->
        ConsumerGroups.assignments(connection, g).filter { it.memberId == m.id }.associate { it.partition to it.generation }
    }
    private fun expire(m: GroupMember) = database.execute(
        "UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second' WHERE group_id=${m.groupId} AND member_id='${m.id}'",
    )
    private fun publish(partition: Int, count: Int) = Publisher(source, topic).publish(List(count) { PublishRecord(byteArrayOf(1), partition = partition) })
    private fun init(): Map<Int, Long> = transaction { GroupProgress.initialize(it, member, generations) }
    private fun positions(g: ConsumerGroup = group): Map<Int, Long> = transaction { GroupProgress.read(it, g, (0 until g.topic.config.partitionCount).toSet()) }
    private fun requests(offsets: Map<Int, Long>): Map<Int, OffsetCommit> = offsets.mapValues { (partition, offset) ->
        OffsetCommit(generations[partition] ?: 1, offset)
    }
    private fun commit(offsets: Map<Int, Long>): Int = transaction { GroupProgress.commit(it, member, requests(offsets)) }

    private fun <T> transaction(name: String? = null, block: (Connection) -> T): T = source.connection.use { connection ->
        if (name != null) connection.createStatement().use { it.execute("SET application_name='$name'") }
        connection.autoCommit = false
        try {
            block(connection).also { connection.commit() }
        } catch (failure: Throwable) {
            try { connection.rollback() } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
            throw failure
        }
    }
    private fun pid(connection: Connection): Int = connection.createStatement().use { statement ->
        statement.executeQuery("SELECT pg_backend_pid()").use { rows -> check(rows.next()); rows.getInt(1) }
    }
    private fun awaitBlocked(name: String, blocker: Int) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            if (database.query("""
                WITH RECURSIVE waiting(pid) AS (
                    SELECT pid FROM pg_stat_activity WHERE application_name='$name'
                    UNION SELECT unnest(pg_blocking_pids(pid)) FROM waiting
                ) SELECT count(*) FROM waiting WHERE pid=$blocker
            """.trimIndent()).single() != "0") return
        }
        fail<Unit>("$name did not block on $blocker")
    }
    private inline fun <reified T> proxy(target: T, crossinline handler: (java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(target!!::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(method, args) } as T
    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try {
        method.invoke(target, *(args ?: emptyArray()))
    } catch (failure: InvocationTargetException) { throw failure.cause!! }
}
