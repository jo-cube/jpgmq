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
import java.time.Instant
import java.util.UUID
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class ConsumerGroupsIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private lateinit var group: ConsumerGroup

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("events", 8)) }
        group = transaction { ConsumerGroups.create(it, topic, GroupConfig("workers")) }
    }

    @AfterEach
    fun cleanup() {
        if (::database.isInitialized) database.close()
    }

    @Test
    fun `groups persist one topic configuration and unowned partitions without initializing offsets`() {
        assertEquals(group, transaction { ConsumerGroups.create(it, topic, GroupConfig("workers")) })
        assertEquals(InitialOffset.LATEST, group.config.initialOffset)
        assertTrue(assignments().isEmpty())
        assertEquals(listOf("8:0"), database.query("SELECT count(*) || ':' || sum(generation) FROM jpgmq.group_assignments WHERE group_id=${group.id}"))
        assertEquals(listOf("LATEST:30000"), database.query("SELECT initial_offset || ':' || lease_millis FROM jpgmq.consumer_groups WHERE id=${group.id}"))
        val earliest = transaction { ConsumerGroups.create(it, topic, GroupConfig("history", InitialOffset.EARLIEST)) }
        assertEquals(InitialOffset.EARLIEST, earliest.config.initialOffset)
        val otherTopic = transaction { Jpgmq.createTopic(it, TopicConfig("other", 2)) }
        listOf(
            { connection: Connection -> ConsumerGroups.create(connection, topic, GroupConfig("workers", InitialOffset.EARLIEST)) },
            { connection: Connection -> ConsumerGroups.create(connection, topic, GroupConfig("workers", lease = Duration.ofSeconds(60))) },
            { connection: Connection -> ConsumerGroups.create(connection, otherTopic, GroupConfig("workers")) },
        ).forEach { conflicting -> assertThrows(IllegalArgumentException::class.java) { transaction(block = conflicting) } }
        assertEquals(group, transaction { ConsumerGroups.create(it, topic, GroupConfig("workers")) })
        assertFalse(database.query("SELECT tablename FROM pg_tables WHERE schemaname='jpgmq'").any { it.contains("committed") })
    }

    @Test
    fun `concurrent group creation and joining produces unique balanced members`() {
        val start = CyclicBarrier(8)
        Executors.newFixedThreadPool(8).use { workers ->
            val results = List(8) { workers.submit(Callable {
                start.await(10, TimeUnit.SECONDS)
                transaction { connection ->
                    val created = ConsumerGroups.create(connection, topic, GroupConfig("concurrent"))
                    created to ConsumerGroups.join(connection, created)
                }
            }) }.map { it.get(20, TimeUnit.SECONDS) }
            assertEquals(1, results.map { it.first.id }.toSet().size)
            assertEquals(8, results.map { it.second.id }.toSet().size)
            val assigned = transaction { ConsumerGroups.assignments(it, results.first().first) }
            assertEquals(8, assigned.size)
            assertEquals(results.map { it.second.id }.toSet(), assigned.map { it.memberId }.toSet())
            assertTrue(assigned.all { it.generation > 0 })
        }
    }

    @Test
    fun `joins are balanced minimally moving and leave unchanged generations untouched`() {
        val a = join()
        var before = assignments()
        assertEquals(8, before.size)
        assertTrue(before.all { it.memberId == a.id && it.generation == 1L })
        val b = join()
        var after = assignments()
        checkTransition(before, after, 4)
        assertEquals(listOf(4, 4), listOf(a, b).map { m -> after.count { it.memberId == m.id } })
        before = after
        val c = join()
        after = assignments()
        checkTransition(before, after, 2)
        assertEquals(listOf(2, 3, 3), listOf(a, b, c).map { m -> after.count { it.memberId == m.id } }.sorted())
        before = after
        val d = join()
        after = assignments()
        checkTransition(before, after, 2)
        assertEquals(listOf(2, 2, 2, 2), listOf(a, b, c, d).map { m -> after.count { it.memberId == m.id } })
        repeat(3) { transaction { ConsumerGroups.reconcile(it, group) } }
        assertEquals(after, assignments())
    }

    @Test
    fun `more members than partitions keep existing owners and give zero or one partition each`() {
        val small = newGroup("small", 2)
        val first = transaction { ConsumerGroups.join(it, small) }
        val second = transaction { ConsumerGroups.join(it, small) }
        val before = transaction { ConsumerGroups.assignments(it, small) }
        repeat(3) { transaction { ConsumerGroups.join(it, small) } }
        assertEquals(before, transaction { ConsumerGroups.assignments(it, small) })
        assertEquals(setOf(first.id, second.id), before.map { it.memberId }.toSet())
    }

    @Test
    fun `graceful leave reassigns promptly and last leave fences partitions until a new join`() {
        val a = join()
        val b = join()
        val before = assignments()
        assertTrue(transaction { ConsumerGroups.leave(it, a) })
        val after = assignments()
        checkTransition(before, after, 4)
        assertTrue(after.all { it.memberId == b.id })
        assertFalse(transaction { ConsumerGroups.leave(it, a) })
        assertEquals(after, assignments())
        assertNull(transaction { ConsumerGroups.heartbeat(it, a) })
        assertTrue(transaction { ConsumerGroups.leave(it, b) })
        assertTrue(assignments().isEmpty())
        val vacant = database.query("SELECT generation FROM jpgmq.group_assignments WHERE group_id=${group.id} ORDER BY partition_id").map(String::toLong)
        assertEquals(after.map { it.generation + 1 }, vacant)
        val replacement = join()
        assertTrue(assignments().all { it.memberId == replacement.id })
        assertEquals(vacant.map { it + 1 }, assignments().map { it.generation })
        assertFalse(validate(b, after))
    }

    @Test
    fun `expired owners cannot heartbeat or validate and reconciliation recovers their partitions`() {
        val a = join()
        val b = join()
        val before = assignments()
        expire(a)
        assertNull(transaction { ConsumerGroups.heartbeat(it, a) })
        assertFalse(validate(a, before))
        assertEquals(4, assignments().size)
        transaction { ConsumerGroups.reconcile(it, group) }
        val after = assignments()
        checkTransition(before, after, 4)
        assertTrue(after.all { it.memberId == b.id })
        assertNull(transaction { ConsumerGroups.heartbeat(it, a) })
        val next = join()
        assertNotEquals(a.id, next.id)
        assertFalse(validate(a, before))
    }

    @Test
    fun `heartbeat extends a database-time lease without changing assignments`() {
        val member = join()
        val before = assignments()
        val until = transaction { connection ->
            val serverBefore = instant(connection, "SELECT clock_timestamp()")
            val renewed = ConsumerGroups.heartbeat(connection, member)!!
            val serverAfter = instant(connection, "SELECT clock_timestamp()")
            assertTrue(renewed >= serverBefore.plus(group.config.lease))
            assertTrue(renewed <= serverAfter.plus(group.config.lease))
            renewed
        }
        assertTrue(until > Instant.EPOCH)
        assertEquals(before, assignments())
        assertNull(transaction { ConsumerGroups.heartbeat(it, GroupMember(group.id, UUID.randomUUID())) })
    }

    @Test
    fun `heartbeat waiting on an unchanged row lock cannot revive a lease that expires during the wait`() {
        val member = join()
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()+interval '100 milliseconds' WHERE member_id='${member.id}'")
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.executeQuery("SELECT 1 FROM jpgmq.group_members WHERE member_id='${member.id}' FOR UPDATE").close() }
            Executors.newSingleThreadExecutor().use { workers ->
                val heartbeat = workers.submit<Instant?> { transaction("lease-wait") { ConsumerGroups.heartbeat(it, member) } }
                try {
                    awaitBlocked("lease-wait", pid(gate))
                    awaitExpired(member)
                    gate.commit() // No tuple update: the expiry predicate must run after lock acquisition.
                    assertNull(heartbeat.get(10, TimeUnit.SECONDS))
                } finally {
                    gate.rollback()
                }
            }
        }
        assertTrue(assignments().isEmpty())
    }

    @Test
    fun `heartbeats on different members do not take the group coordination lock`() {
        val a = join()
        val b = join()
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.executeQuery("SELECT 1 FROM jpgmq.consumer_groups WHERE id=${group.id} FOR NO KEY UPDATE").close() }
            Executors.newSingleThreadExecutor().use { workers ->
                val waiting = workers.submit { transaction("join-blocked") { ConsumerGroups.join(it, group) } }
                try {
                    awaitBlocked("join-blocked", pid(gate))
                    assertNotNull(transaction { ConsumerGroups.heartbeat(it, a) })
                    assertNotNull(transaction { ConsumerGroups.heartbeat(it, b) })
                    val unrelated = newGroup("unrelated", 2)
                    val other = transaction { ConsumerGroups.join(it, unrelated) }
                    assertNotNull(transaction { ConsumerGroups.heartbeat(it, other) })
                    assertEquals(2, transaction { ConsumerGroups.assignments(it, unrelated) }.size)
                } finally {
                    gate.rollback()
                }
                waiting.get(10, TimeUnit.SECONDS)
            }
        }
    }

    @Test
    fun `simultaneous reconcilers publish one consistent assignment without generation churn`() {
        val a = join()
        repeat(3) { join() }
        val before = assignments()
        expire(a)
        val start = CyclicBarrier(6)
        Executors.newFixedThreadPool(6).use { workers ->
            List(6) { workers.submit {
                start.await(10, TimeUnit.SECONDS)
                transaction { ConsumerGroups.reconcile(it, group) }
            } }.forEach { it.get(15, TimeUnit.SECONDS) }
        }
        val after = assignments()
        checkTransition(before, after, 2)
        assertEquals(listOf(2, 3, 3), after.groupingBy { it.memberId }.eachCount().values.sorted())
        transaction { ConsumerGroups.reconcile(it, group) }
        assertEquals(after, assignments())
    }

    @Test
    fun `ownership check pins assignment until its transaction commits even if the lease expires`() {
        val single = newGroup("pinned", 1)
        val member = transaction { ConsumerGroups.join(it, single) }
        val owned = transaction { ConsumerGroups.assignments(it, single) }
        source.connection.use { validation ->
            validation.autoCommit = false
            assertTrue(ConsumerGroups.lockOwnership(validation, member, owned.associate { it.partition to it.generation }))
            expire(member)
            Executors.newSingleThreadExecutor().use { workers ->
                val replacement = workers.submit<GroupMember> { transaction("pinned-rebalance") { ConsumerGroups.join(it, single) } }
                try {
                    awaitBlocked("pinned-rebalance", pid(validation))
                    assertFalse(replacement.isDone)
                    assertNull(transaction { ConsumerGroups.heartbeat(it, member) })
                    validation.commit()
                    val current = replacement.get(10, TimeUnit.SECONDS)
                    val after = transaction { ConsumerGroups.assignments(it, single) }
                    assertEquals(current.id, after.single().memberId)
                    assertEquals(owned.single().generation + 1, after.single().generation)
                    assertFalse(validate(member, owned))
                    assertTrue(validate(current, after))
                } finally {
                    validation.rollback()
                }
            }
        }
    }

    @Test
    fun `database timeout releases ownership pinned by a paused session so an expired member is replaced`() {
        val bounded = transaction { connection ->
            val tiny = Jpgmq.createTopic(connection, TopicConfig("bounded", 1))
            ConsumerGroups.create(connection, tiny, GroupConfig("bounded", lease = Duration.ofSeconds(2)))
        }
        val a = transaction { ConsumerGroups.join(it, bounded) }
        val before = transaction { ConsumerGroups.assignments(it, bounded) }
        source.connection.use { paused ->
            paused.autoCommit = false
            val backend = pid(paused)
            assertTrue(ConsumerGroups.lockOwnership(paused, a, tokens(a, before)))
            Executors.newSingleThreadExecutor().use { workers ->
                val replacement = workers.submit<GroupMember> {
                    transaction("paused-replacement") { connection ->
                        connection.createStatement().use { it.execute("SET LOCAL transaction_timeout='10s'") }
                        ConsumerGroups.join(connection, bounded)
                    }
                }
                try {
                    awaitBlocked("paused-replacement", backend)
                    // The caller deliberately stops issuing SQL. PostgreSQL ends its idle transaction.
                    val b = replacement.get(10, TimeUnit.SECONDS)
                    assertNotEquals(a.id, b.id)
                    val after = transaction { ConsumerGroups.assignments(it, bounded) }
                    assertEquals(b.id, after.single().memberId)
                    assertEquals(2L, after.single().generation)
                    assertFalse(validate(a, before))
                    assertThrows(SQLException::class.java) { pid(paused) }
                } finally {
                    try { paused.rollback() } catch (_: SQLException) { /* Server already ended the session. */ }
                }
            }
        }
    }

    @Test
    fun `coordination preserves a caller timeout and its local default does not escape the transaction`() {
        val a = join()
        source.connection.use { connection ->
            connection.autoCommit = false
            connection.createStatement().use { it.execute("SET LOCAL transaction_timeout='5s'") }
            assertTrue(ConsumerGroups.lockOwnership(connection, a, tokens(a, assignments())))
            assertEquals("5s", setting(connection, "transaction_timeout"))
            assertNotNull(ConsumerGroups.heartbeat(connection, a))
            assertEquals("5s", setting(connection, "transaction_timeout"))
            connection.commit()
            assertEquals("0", setting(connection, "transaction_timeout"))
            connection.commit()
            assertTrue(ConsumerGroups.lockOwnership(connection, a, tokens(a, assignments())))
            assertEquals("30s", setting(connection, "transaction_timeout"))
            connection.rollback()
            assertEquals("0", setting(connection, "transaction_timeout"))
            connection.rollback()
        }
    }

    @Test
    fun `heartbeats bound their transaction even when an expired lease is rejected`() {
        val member = join()
        source.connection.use { connection ->
            connection.autoCommit = false
            assertNotNull(ConsumerGroups.heartbeat(connection, member))
            assertEquals("30s", setting(connection, "transaction_timeout"))
            connection.commit()
            assertEquals("0", setting(connection, "transaction_timeout"))
            connection.commit()
            expire(member)
            assertNull(ConsumerGroups.heartbeat(connection, member))
            assertEquals("30s", setting(connection, "transaction_timeout"))
            connection.rollback()
        }
    }

    @Test
    fun `concurrent ownership checks share the group lock and can complete independently`() {
        val a = join()
        val b = join()
        val owned = assignments()
        source.connection.use { first ->
            first.autoCommit = false
            assertTrue(ConsumerGroups.lockOwnership(first, a, tokens(a, owned)))
            Executors.newSingleThreadExecutor().use { workers ->
                assertTrue(workers.submit<Boolean> { validate(b, owned) }.get(5, TimeUnit.SECONDS))
            }
            first.rollback()
        }
    }

    @Test
    fun `ownership checked after a rebalance lock wait rejects the previous generation`() {
        val a = join()
        val before = assignments()
        source.connection.use { change ->
            change.autoCommit = false
            ConsumerGroups.join(change, group)
            Executors.newSingleThreadExecutor().use { workers ->
                val validating = workers.submit<Boolean> { transaction("stale-validation") { ConsumerGroups.lockOwnership(it, a, tokens(a, before)) } }
                try {
                    awaitBlocked("stale-validation", pid(change))
                    change.commit()
                    assertFalse(validating.get(10, TimeUnit.SECONDS))
                } finally {
                    change.rollback()
                }
            }
        }
        val own = assignments().filter { it.memberId == a.id }
        assertTrue(validate(a, own))
        assertFalse(transaction { ConsumerGroups.lockOwnership(it, a, mapOf(own.first().partition to own.first().generation + 1)) })
        assertFalse(transaction { ConsumerGroups.lockOwnership(it, a, mapOf(999 to 1L)) })
    }

    @Test
    fun `generation fencing rejects old tokens when a partition returns to the same member`() {
        val a = join()
        val first = assignments()
        val b = join()
        val shared = assignments()
        val transferred = shared.first { it.memberId == b.id }.partition
        assertTrue(transaction { ConsumerGroups.leave(it, b) })
        val returned = assignments()
        assertTrue(returned.all { it.memberId == a.id })
        assertEquals(3L, returned.first { it.partition == transferred }.generation)
        assertFalse(transaction { ConsumerGroups.lockOwnership(it, a, mapOf(transferred to first[transferred].generation)) })
        assertTrue(validate(a, returned))
        val unchanged = shared.first { it.memberId == a.id }
        assertTrue(transaction { ConsumerGroups.lockOwnership(it, a, mapOf(unchanged.partition to unchanged.generation)) })
    }

    @Test
    fun `conflicting concurrent group creation keeps the committed winning definition`() {
        source.connection.use { winner ->
            winner.autoCommit = false
            val created = ConsumerGroups.create(winner, topic, GroupConfig("creation-race", InitialOffset.EARLIEST))
            ConsumerGroups.join(winner, created)
            Executors.newSingleThreadExecutor().use { workers ->
                val conflicting = workers.submit<Boolean> {
                    try {
                        transaction("conflicting-create") { ConsumerGroups.create(it, topic, GroupConfig("creation-race")) }
                        false
                    } catch (_: IllegalArgumentException) {
                        true
                    }
                }
                try {
                    awaitBlocked("conflicting-create", pid(winner))
                    winner.commit()
                    assertTrue(conflicting.get(10, TimeUnit.SECONDS))
                } finally {
                    winner.rollback()
                }
                assertEquals(created, transaction { ConsumerGroups.create(it, topic, created.config) })
                assertEquals(8, transaction { ConsumerGroups.assignments(it, created) }.size)
            }
        }
    }

    @Test
    fun `validation uses fresh database time after waiting for the group lock`() {
        val a = join()
        val before = assignments()
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()+interval '100 milliseconds' WHERE member_id='${a.id}'")
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.executeQuery("SELECT 1 FROM jpgmq.consumer_groups WHERE id=${group.id} FOR NO KEY UPDATE").close() }
            Executors.newSingleThreadExecutor().use { workers ->
                val validating = workers.submit<Boolean> { transaction("expired-validation") { ConsumerGroups.lockOwnership(it, a, tokens(a, before)) } }
                try {
                    awaitBlocked("expired-validation", pid(gate))
                    awaitExpired(a)
                    gate.commit()
                    assertFalse(validating.get(10, TimeUnit.SECONDS))
                } finally {
                    gate.rollback()
                }
            }
        }
    }

    @Test
    fun `rolling back transfer leaves old ownership authoritative and no registered newcomer`() {
        val a = join()
        val before = assignments()
        lateinit var newcomer: GroupMember
        source.connection.use { change ->
            change.autoCommit = false
            newcomer = ConsumerGroups.join(change, group)
            assertEquals(2, ConsumerGroups.assignments(change, group).map { it.memberId }.toSet().size)
            Executors.newSingleThreadExecutor().use { workers ->
                val validating = workers.submit<Boolean> { transaction("rolled-back-validation") { ConsumerGroups.lockOwnership(it, a, tokens(a, before)) } }
                try {
                    awaitBlocked("rolled-back-validation", pid(change))
                    change.rollback()
                    assertTrue(validating.get(10, TimeUnit.SECONDS))
                } finally {
                    change.rollback()
                }
            }
        }
        assertEquals(before, assignments())
        assertNull(transaction { ConsumerGroups.heartbeat(it, newcomer) })
    }

    @Test
    fun `SQL cancellation midway through transfer rolls back assignment membership and generations`() {
        join()
        val before = assignments()
        database.execute("""
            CREATE FUNCTION jpgmq.cancel_group_transfer() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN RAISE EXCEPTION 'injected cancellation' USING ERRCODE='57014'; END ${'$'}${'$'};
            CREATE TRIGGER cancel_group_transfer BEFORE UPDATE ON jpgmq.group_assignments
                FOR EACH ROW WHEN (NEW.partition_id=5) EXECUTE FUNCTION jpgmq.cancel_group_transfer()
        """.trimIndent())
        assertEquals("57014", assertThrows(SQLException::class.java) { join() }.sqlState)
        assertEquals(before, assignments())
        assertEquals(listOf("1"), database.query("SELECT count(*) FROM jpgmq.group_members WHERE group_id=${group.id}"))
        database.execute("DROP TRIGGER cancel_group_transfer ON jpgmq.group_assignments")
        join()
        checkTransition(before, assignments(), 4)
    }

    @Test
    fun `backend disconnection during uncommitted transfer rolls back and permits recovery`() {
        val a = join()
        val before = assignments()
        source.connection.use { lost ->
            lost.autoCommit = false
            ConsumerGroups.join(lost, group)
            val backend = pid(lost)
            database.executeAsAdmin("SELECT pg_terminate_backend($backend)")
            assertThrows(SQLException::class.java) { lost.commit() }
        }
        assertEquals(before, assignments())
        assertTrue(validate(a, before))
        assertNotNull(transaction { ConsumerGroups.heartbeat(it, a) })
        join()
        checkTransition(before, assignments(), 4)
    }

    @Test
    fun `closed or inaccessible connections do not remove or renew membership and expired owners are replaced`() {
        val a = join()
        val before = assignments()
        source.assertReleased() // Membership survives closing all its registration connections.
        assertEquals(before, assignments())
        val bad = database.dataSource("wrong-password")
        assertEquals("28P01", assertThrows(SQLException::class.java) { bad.connection.use { ConsumerGroups.heartbeat(it, a) } }.sqlState)
        assertEquals(before, assignments())
        expire(a)
        val b = join()
        assertTrue(assignments().all { it.memberId == b.id })
        assertFalse(validate(a, before))
    }

    @Test
    fun `generation exhaustion aborts the full transfer instead of wrapping or partially assigning`() {
        join()
        database.execute("UPDATE jpgmq.group_assignments SET generation=${Long.MAX_VALUE} WHERE group_id=${group.id}")
        val before = assignments()
        transaction { ConsumerGroups.reconcile(it, group) } // Unchanged owners do not increment anything.
        assertEquals(before, assignments())
        assertEquals("22003", assertThrows(SQLException::class.java) { join() }.sqlState)
        assertEquals(before, assignments())
        assertEquals(listOf("1"), database.query("SELECT count(*) FROM jpgmq.group_members WHERE group_id=${group.id}"))
    }

    @Test
    fun `database constraints reject cross-topic cross-group duplicate and malformed assignments`() {
        val a = join()
        val other = newGroup("other", 2)
        val b = transaction { ConsumerGroups.join(it, other) }
        val invalid = listOf(
            "UPDATE jpgmq.group_assignments SET member_id='${b.id}' WHERE group_id=${group.id}",
            "UPDATE jpgmq.group_assignments SET topic_id=${other.topic.id} WHERE group_id=${group.id}",
            "UPDATE jpgmq.group_assignments SET partition_id=8 WHERE group_id=${group.id} AND partition_id=0",
            "UPDATE jpgmq.group_assignments SET generation=0 WHERE group_id=${group.id}",
            "UPDATE jpgmq.group_assignments SET generation=-1 WHERE group_id=${group.id}",
            "UPDATE jpgmq.consumer_groups SET lease_millis=0 WHERE id=${group.id}",
            "UPDATE jpgmq.consumer_groups SET initial_offset='MIDDLE' WHERE id=${group.id}",
            "UPDATE jpgmq.group_members SET lease_until='infinity' WHERE group_id=${group.id}",
            "INSERT INTO jpgmq.group_members(group_id,member_id,lease_until) VALUES (${group.id},'${a.id}',clock_timestamp())",
            "DELETE FROM jpgmq.group_members WHERE group_id=${group.id} AND member_id='${a.id}'",
            "INSERT INTO jpgmq.group_assignments SELECT * FROM jpgmq.group_assignments WHERE group_id=${group.id} AND partition_id=0",
        )
        invalid.forEach { sql -> assertThrows(SQLException::class.java, { database.execute(sql) }, sql) }
        assertTrue(validate(a, assignments()))
    }

    @Test
    fun `operations reject auto-commit stronger isolation and invalid ownership requests`() {
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { ConsumerGroups.join(connection, group) }
            assertThrows(IllegalArgumentException::class.java) { ConsumerGroups.create(connection, topic, group.config) }
            connection.autoCommit = false
            connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            assertThrows(IllegalArgumentException::class.java) { ConsumerGroups.reconcile(connection, group) }
            connection.rollback()
        }
        val a = join()
        listOf(emptyMap(), mapOf(-1 to 1L), mapOf(0 to 0L)).forEach { invalid ->
            assertThrows(IllegalArgumentException::class.java) { transaction { ConsumerGroups.lockOwnership(it, a, invalid) } }
        }
        assertTrue(validate(a, assignments()))
    }

    @Test
    fun `coordination scales by bulk transfer with constant query counts and indexed heartbeats`() {
        val large = newGroup("cost", 10_000)
        val report = StringBuilder("PostgreSQL coordination diagnostic: 10,000 partitions, 30s leases, JDK ${System.getProperty("java.version")}\n")
        fun <T> measure(name: String, block: (Connection) -> T): T = transaction { physical ->
            val count = AtomicInteger()
            val measured = proxy(physical) { method, args ->
                if (method.name == "getTransactionIsolation") count.incrementAndGet() // pgJDBC issues SHOW.
                val result = invoke(physical, method, args)
                if (result is PreparedStatement) proxy(result) { operation, parameters ->
                    if (operation.name in listOf("executeQuery", "executeUpdate", "executeBatch")) count.incrementAndGet()
                    invoke(result, operation, parameters)
                } else if (result is java.sql.Statement) proxy<java.sql.Statement>(result) { operation, parameters ->
                    if (operation.name in listOf("executeQuery", "executeUpdate", "execute")) count.incrementAndGet()
                    invoke(result, operation, parameters)
                } else result
            }
            val start = System.nanoTime()
            block(measured).also { report.appendLine("$name: ${count.get()} queries, ${(System.nanoTime() - start) / 1e6} ms (excluding commit)") }
        }
        val a = measure("first join") { ConsumerGroups.join(it, large) }
        measure("second join") { ConsumerGroups.join(it, large) }
        measure("unchanged reconcile") { ConsumerGroups.reconcile(it, large) }
        measure("heartbeat") { assertNotNull(ConsumerGroups.heartbeat(it, a)) }
        val owned = transaction { ConsumerGroups.assignments(it, large) }
        measure("validate 5000 partitions") { assertTrue(ConsumerGroups.lockOwnership(it, a, tokens(a, owned))) }
        measure("leave") { assertTrue(ConsumerGroups.leave(it, a)) }
        val remaining = transaction { ConsumerGroups.assignments(it, large) }.first().memberId
        source.connection.use { connection ->
            connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS) $heartbeatSql").use { statement ->
                statement.setLong(1, large.id)
                statement.setObject(2, remaining)
                statement.executeQuery().use { rows -> while (rows.next()) report.appendLine(rows.getString(1)) }
            }
        }
        assertTrue(report.contains("group_members_pkey"), report.toString())
        Files.createDirectories(Path.of("build/coordination"))
        Files.writeString(Path.of("build/coordination/costs.txt"), report)
        assertEquals(10_000, transaction { ConsumerGroups.assignments(it, large) }.size)
    }

    @Test
    fun `V4 upgrade preserves published records and topic counters`() {
        TestDatabase().use { legacy ->
            val ds = legacy.dataSource()
            Flyway.configure().dataSource(ds).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("3").load().migrate()
            val oldTopic = ds.connection.use { connection ->
                connection.autoCommit = false
                Jpgmq.createTopic(connection, TopicConfig("old", 1)).also { connection.commit() }
            }
            Publisher(ds, oldTopic).publish(PublishRecord(byteArrayOf(1), partition = 0))
            Jpgmq.initialize(ds)
            PartitionReader(ds, oldTopic).use { assertEquals(0L, it.read(0, 0).records.single().offset) }
            assertEquals(1L, Publisher(ds, oldTopic).publish(PublishRecord(null, partition = 0)).offset)
            assertEquals(listOf("0"), legacy.query("SELECT count(*) FROM jpgmq.consumer_groups"))
        }
    }

    private fun newGroup(name: String, partitions: Int): ConsumerGroup = transaction { connection ->
        val created = Jpgmq.createTopic(connection, TopicConfig("topic_$name", partitions))
        ConsumerGroups.create(connection, created, GroupConfig(name))
    }

    private fun join(): GroupMember = transaction { ConsumerGroups.join(it, group) }
    private fun assignments(): List<PartitionOwnership> = transaction { ConsumerGroups.assignments(it, group) }
    private fun tokens(member: GroupMember, owned: List<PartitionOwnership>): Map<Int, Long> =
        owned.filter { it.memberId == member.id }.associate { it.partition to it.generation }
    private fun validate(member: GroupMember, owned: List<PartitionOwnership>): Boolean =
        transaction { ConsumerGroups.lockOwnership(it, member, tokens(member, owned)) }

    private fun expire(member: GroupMember) = database.execute(
        "UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second' WHERE group_id=${member.groupId} AND member_id='${member.id}'",
    )

    private fun checkTransition(before: List<PartitionOwnership>, after: List<PartitionOwnership>, moved: Int) {
        assertEquals(before.size, after.size)
        assertEquals(before.map { it.partition }, after.map { it.partition })
        assertEquals(moved, before.zip(after).count { (old, next) -> old.memberId != next.memberId })
        before.zip(after).forEach { (old, next) ->
            assertEquals(old.generation + if (old.memberId == next.memberId) 0 else 1, next.generation)
        }
    }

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

    private fun setting(connection: Connection, name: String): String = connection.createStatement().use { statement ->
        statement.executeQuery("SHOW $name").use { rows -> check(rows.next()); rows.getString(1) }
    }

    private fun instant(connection: Connection, sql: String): Instant = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> check(rows.next()); rows.getTimestamp(1).toInstant() }
    }

    private fun awaitBlocked(name: String, blocker: Int) = awaitCondition("$name did not block on $blocker") {
        database.query("SELECT count(*) FROM pg_stat_activity WHERE application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single() != "0"
    }

    private fun awaitExpired(member: GroupMember) = awaitCondition("Member lease did not expire") {
        database.query("SELECT (clock_timestamp() >= lease_until)::text FROM jpgmq.group_members WHERE group_id=${member.groupId} AND member_id='${member.id}'").single() == "true"
    }

    private fun awaitCondition(message: String, condition: () -> Boolean) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) if (condition()) return
        fail<Unit>(message)
    }

    private inline fun <reified T> proxy(target: T, crossinline handler: (java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(target!!::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(method, args) } as T

    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try {
        method.invoke(target, *(args ?: emptyArray()))
    } catch (failure: InvocationTargetException) {
        throw failure.cause!!
    }
}
