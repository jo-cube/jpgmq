package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

internal class ListenerTest : StorageFixture() {
    private val last get() = TopicPartition(topic, 3)
    private val config = ConsumerConfig("workers") {
        automaticCleanup = false // Count only the read and close statements.
        autoOffsetReset = AutoOffsetReset.EARLIEST
        maxPollRecords = 1
        fetchMaxBytes = 1
    }
    private fun owner(pool: DataSource = source) = Consumer(pool, config)
    private fun waiting() = scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL").toInt()

    @Test fun `all callbacks run on the caller with the pool worker and lock available`() {
        publish(2, 3)
        val caller = Thread.currentThread()
        val order = mutableListOf<String>()
        oneSlot(source).use { pool ->
            owner(pool).use { c ->
                fun checkCall(label: String, ps: Collection<TopicPartition>) {
                    assertSame(caller, Thread.currentThread())
                    assertTrue(ps.isNotEmpty())
                    pool.connection.use { loan ->
                        loan.createStatement().use { it.execute("SELECT 1") }
                    }
                    assertThrows(IllegalStateException::class.java) { c.poll(ZERO) }
                    assertThrows(IllegalStateException::class.java) { c.subscribe(topic) }
                    assertThrows(IllegalStateException::class.java) { c.close() }
                    val other = FutureTask { assertThrows(IllegalStateException::class.java) { c.assignment() } }
                    Thread.startVirtualThread(other)
                    other.get(2, SECONDS)
                    c.commit()
                    order.add(label)
                }
                c.subscribe(subscription, object : ConsumerRebalanceListener {
                    override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                        assertTrue(c.assignment().intersect(partitions.toSet()).isEmpty())
                        checkCall("lost", partitions)
                    }
                    override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                        assertTrue(c.assignment().containsAll(partitions))
                        checkCall("assigned", partitions)
                        c.seek(last, 1)
                    }
                    override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                        assertTrue(c.assignment().containsAll(partitions))
                        checkCall("revoked", partitions)
                    }
                })
                assertEquals(1, c.poll(ZERO).single().offset)
                c.commit()
                db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                assertEquals(1, c.poll(ZERO).single().offset)
                c.close()
                assertEquals(listOf("assigned", "lost", "assigned", "revoked"), order)
            }
        }
    }

    @Test fun `only assignment retries after a throw and revocation still protects open work`() {
        repeat(2) { publish(p = 3) }
        val error = SQLException("try again")
        var assigned = 0
        var revoked = 0
        owner().use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    if (++assigned == 1) throw error
                }
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    if (last !in partitions) return
                    assertEquals(2, waiting())
                    revoked++
                    throw error
                }
            })
            assertSame(error, runCatching { c.poll(ZERO) }.exceptionOrNull())
            assertEquals(0, c.poll(ZERO).single().offset)
            consumer().use { other ->
                other.poll(ZERO)
                assertSame(error, runCatching { c.poll(ZERO) }.exceptionOrNull())
                assertEquals(2, waiting())
                assertTrue(c.poll(ZERO).isEmpty())
                assertEquals(1, waiting())
                c.commit()
                c.poll(ZERO)
                assertEquals(0, waiting())
                assertEquals(1, other.poll(ZERO).single().offset)
                assertEquals(2, assigned)
                assertEquals(1, revoked)
            }
        }
    }

    @Test fun `a partition lost after its assignment failed is not reported while another member owns it`() {
        val error = SQLException("try again")
        val events = mutableListOf<Pair<String, Set<TopicPartition>>>()
        owner().use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    events.add("assigned" to partitions.toSet())
                    if (events.size == 1) throw error
                }
                override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                    events.add("lost" to partitions.toSet())
                }
            })
            assertSame(error, runCatching { c.poll(ZERO) }.exceptionOrNull())
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            consumer().use { other ->
                other.poll(ZERO)
                val all = other.assignment()
                assertEquals(4, all.size)
                repeat(3) { c.poll(ZERO) }
                assertEquals(listOf("assigned" to all, "lost" to all), events)
                other.poll(ZERO) // Hand over a fair share.
                c.poll(ZERO)
                assertEquals(2, c.assignment().size)
                assertEquals("assigned" to c.assignment(), events.last())
                assertEquals(3, events.size)
            }
        }
    }

    @Test fun `a successful revoke is never repeated while work finishes two polls later`() {
        repeat(4) { publish(p = 3) }
        var revokes = 0
        owner().use { c ->
            lateinit var first: ConsumerBatch
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    if (last !in partitions) return
                    revokes++
                    c.commit(first) { tx ->
                        tx.createStatement().use { it.execute("CREATE TABLE done(n int)") }
                    }
                }
            })
            first = c.poll(ZERO)
            val second = c.poll(ZERO)
            consumer().use { other ->
                other.poll(ZERO)
                repeat(3) { assertTrue(c.poll(ZERO).isEmpty()) }
                assertEquals(1, waiting())
                c.commit(second)
                c.poll(ZERO)
                assertEquals(1, revokes)
                assertEquals(listOf(2L, 3L), other.poll(ZERO).map { it.offset })
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a withdrawal or successor death inside revoke requires fresh assignment`(death: Boolean) {
        publish(2, 3)
        val events = mutableListOf<String>()
        owner().use { c ->
            consumer().use { other ->
                c.subscribe(topic, object : ConsumerRebalanceListener {
                    override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                        if (last in partitions) events.add("assigned")
                    }
                    override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                        if (last !in partitions || events.size != 1) return
                        events.add("revoked")
                        if (death) {
                            db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id IN " +
                                "(SELECT next_member_id FROM jpgmq.assignments)")
                            Membership(source, config, subscription).rebalance()
                        } else other.close()
                        c.commit()
                    }
                })
                c.poll(ZERO)
                other.poll(ZERO)
                c.commit() // Observe the announcement with buffered records.
                val next = c.poll(ZERO).ifEmpty { c.poll(ZERO) }
                assertEquals(1, next.single().offset)
                assertEquals(listOf("assigned", "revoked", "assigned"), events)
                assertEquals("2", scalar("SELECT generation FROM jpgmq.assignments WHERE partition_id=3"))
            }
        }
    }

    @Test fun `a lost commit reply advances the generation without losing local state`() {
        publish(2)
        val pool = LostReplies(source)
        var assignments = 0
        owner(pool).use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) { assignments++ }
                override fun onPartitionsLost(partitions: Collection<TopicPartition>) = fail<Unit>("false loss")
            })
            val first = c.poll(ZERO)
            pool.loseWrite = true
            c.commit(first)
            assertFalse(pool.loseWrite)
            assertEquals(1, c.poll(ZERO).single().offset)
            assertEquals(1, assignments)
        }
    }

    @Test fun `generation change during assignment prevents first delivery and loss runs once even on failure`() {
        publish()
        val error = IllegalStateException()
        var assigns = 0
        var losses = 0
        owner().use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    if (++assigns == 1) db.execute("UPDATE jpgmq.assignments SET generation=generation+1 WHERE partition_id=0")
                }
                override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                    assertEquals(0, partitions.single().partition)
                    if (++losses == 1) throw error
                }
            })
            assertTrue(c.poll(ZERO).isEmpty())
            assertSame(error, runCatching { c.poll(ZERO) }.exceptionOrNull())
            assertEquals(0, c.poll(ZERO).single().offset)
            assertEquals(2, assigns)
            assertEquals(1, losses)
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `heartbeats run inside assignment only until the poll deadline`(late: Boolean) {
        publish()
        val beats = AtomicInteger()
        val pool = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val rows = statement.executeQuery()
                if ("SET lease_until" in statement.toString()) beats.incrementAndGet()
                return rows
            }
        }
        val short = ConsumerConfig("workers") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            sessionTimeout = Duration.ofMillis(450)
            maxPollInterval = Duration.ofMillis(if (late) 1200 else 6000)
        }
        var first = true
        var lost = false
        Consumer(pool, short).use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    if (!first) return
                    first = false
                    val before = beats.get()
                    eventually { beats.get() >= before + 4 }
                    if (late) eventually { scalar("SELECT lease_until<=clock_timestamp() FROM jpgmq.members") == "t" }
                }
                override fun onPartitionsLost(partitions: Collection<TopicPartition>) { lost = true }
            })
            if (late) assertTrue(c.poll(ZERO).isEmpty())
            assertEquals(0, c.poll(ZERO).single().offset)
            assertEquals(late, lost)
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `timed out close leaves automatically after a callback or hanging read`(inCallback: Boolean) {
        publish()
        val pool = FetchGate(source)
        if (inCallback) pool.proceed.countDown()
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val c = owner(pool)
        val closer = Thread.currentThread()
        var revokes = 0
        c.subscribe(topic, object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                entered.countDown()
                release.pass()
                c.commit()
            }
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                assertSame(closer, Thread.currentThread())
                revokes++
                c.commit()
            }
        })
        val poll = FutureTask { runCatching { c.poll(ZERO) } }
        Thread.startVirtualThread(poll)
        try {
            if (inCallback) entered.pass() else pool.entered.pass()
            assertThrows(TimeoutException::class.java) { c.close(ZERO) }
        } finally {
            release.countDown()
            pool.proceed.countDown()
        }
        eventually { scalar("SELECT count(*) FROM jpgmq.members") == "0" }
        assertInstanceOf(IllegalStateException::class.java, poll.get(3, SECONDS).exceptionOrNull())
        c.close()
        assertEquals(0, revokes)
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a lost or killed release does not repeat a successful callback`(stored: Boolean) {
        var armed = true
        val pool = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (armed && "SET member_id=coalesce" in statement.toString()) {
                    armed = false
                    if (stored) statement.executeQuery().close()
                    else connection.createStatement().use { it.execute("SELECT pg_terminate_backend(pg_backend_pid())") }
                    throw SQLException("No reply", "08006")
                }
                return statement.executeQuery()
            }
        }
        var calls = 0
        owner(pool).use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    if (last in partitions) calls++
                }
            })
            c.poll(ZERO)
            consumer().use { other ->
                other.poll(ZERO)
                c.poll(ZERO)
                assertFalse(armed)
                c.poll(ZERO)
                other.poll(ZERO)
                assertTrue(last in other.assignment())
                assertEquals(1, calls)
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `an unacknowledged delivery or failing listener cannot extend the notice deadline`(fail: Boolean) {
        var now = 0L
        var calls = 0
        val events = object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                calls++
                if (fail) error("still working")
            }
        }
        val state = Consumption(source, config, subscription, events) { now }
        publish(p = 3)
        try {
            state.fetch()
            state.notify(Notice.ASSIGNED, false)
            state.deliver()
            consumer().use { other ->
                other.poll(ZERO)
                state.fetch()
                assertEquals(Notice.REVOKED, state.notice())
                assertEquals(fail, runCatching { state.notify(Notice.REVOKED, false) }.isFailure)
                now += config.maxPollInterval.toNanos() - 1
                state.fetch()
                assertNull(state.notice())
                assertTrue(waiting() > 0)
                now++
                state.fetch()
                assertEquals(0, waiting())
                assertEquals(1, calls)
                assertEquals(0, other.poll(ZERO).single().offset)
            }
        } finally { state.leave() }
    }

    @Test fun `loss revocation assignment and first delivery occur in order in one poll`() {
        val order = mutableListOf<String>()
        val first = TopicPartition(topic, 0)
        owner().use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                    order.add("lost")
                    assertEquals(first, partitions.single())
                }
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    order.add("revoked")
                }
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    assertEquals(0L, c.position(first))
                    order.add("assigned")
                }
            })
            c.poll(ZERO)
            order.clear()
            publish()
            consumer().use { other ->
                other.poll(ZERO)
                db.execute("UPDATE jpgmq.assignments SET generation=generation+1 WHERE partition_id=0")
                assertEquals(0L, c.poll(ZERO).single().offset)
                assertEquals(listOf("lost", "revoked", "assigned"), order)
            }
        }
    }

    @Test fun `close retries never queue more ownership checks behind an abandoned read`() {
        val pool = FetchGate(source)
        val c = owner(pool)
        var calls = 0
        c.subscribe(topic, object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { calls++ }
        })
        try {
            c.poll(Duration.ofMillis(100))
            pool.entered.pass()
            repeat(8) { assertThrows(TimeoutException::class.java) { c.close(ZERO) } }
            pool.calls.set(0)
        } finally {
            pool.proceed.countDown()
            c.close()
        }
        assertEquals(0, calls)
        assertEquals(1, pool.calls.get()) // Only leave. The abandoned check never borrows.
    }

    @Test fun `a failed shutdown callback propagates after leaving and does not repeat`() {
        val failure = SQLException("shutdown")
        val c = owner()
        c.subscribe(topic, object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { throw failure }
        })
        c.poll(ZERO)
        assertSame(failure, runCatching { c.close() }.exceptionOrNull())
        c.close()
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `commit on loss can fail once and the next poll resumes`(saved: Boolean) {
        repeat(2) { publish() }
        var calls = 0
        owner().use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    calls++
                    c.commit()
                }
            })
            val first = c.poll(ZERO)
            if (saved) c.commit(first)
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            if (!saved) assertThrows(CommitException::class.java) { c.poll(ZERO) }
            assertEquals(if (saved) 1L else 0L, c.poll(ZERO).single().offset)
            assertEquals(1, calls)
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `rollback with a waiting successor retires old batches before revoke`(old: Boolean) {
        publish(p = 3)
        var calls = 0
        owner().use { c ->
            lateinit var batch: ConsumerBatch
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    if (last !in partitions) return
                    calls++
                    if (old) c.commit(batch) else c.commit()
                }
            })
            batch = c.poll(ZERO)
            consumer().use { other ->
                other.poll(ZERO)
                assertThrows(SQLException::class.java) { c.commit(batch) { throw SQLException("rollback") } }
                if (old) assertThrows(CommitException::class.java) { c.poll(ZERO) }
                c.poll(ZERO)
                assertEquals(1, calls)
                assertEquals(0, other.poll(ZERO).single().offset)
            }
        }
    }

    @ParameterizedTest @ValueSource(strings = ["close", "loss", "join"])
    fun `abandoned first read cannot end an unseen assignment`(action: String) {
        val pool = FetchGate(source)
        val seen = mutableSetOf<TopicPartition>()
        val ends = mutableListOf<TopicPartition>()
        owner(pool).use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) { seen.addAll(partitions) }
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { ends.addAll(partitions) }
            })
            try {
                assertTrue(c.poll(Duration.ofMillis(100)).isEmpty())
                pool.entered.pass()
                if (action == "loss") db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            } finally { pool.proceed.countDown() }
            if (action == "close") c.close() else consumer().use { other ->
                if (action == "join") other.poll(ZERO)
                repeat(2) { c.poll(ZERO) }
                assertTrue(seen.isNotEmpty())
            }
            assertTrue(ends.isEmpty())
        }
    }

    @Test fun `offline close reports loss and preserves both failures`() {
        val pool = object : Intercept(source) {
            var offline = false
            override fun getConnection(): Connection {
                if (offline) throw SQLException("unavailable")
                return super.getConnection()
            }
        }
        val c = owner(pool)
        var lost = 0
        c.subscribe(topic, object : ConsumerRebalanceListener {
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                lost += partitions.size
                error("discard")
            }
        })
        c.poll(ZERO)
        pool.offline = true
        val failure = assertThrows(SQLException::class.java) { c.close() }
        assertEquals(4, lost)
        assertEquals("discard", failure.suppressed.first().message)
    }

    @Test fun `timed out close leaves automatically after the effects block commits`() {
        publish()
        val c = owner()
        c.subscribe(topic, object : ConsumerRebalanceListener {})
        val batch = c.poll(ZERO)
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val task = FutureTask { c.commit(batch) { entered.countDown(); release.pass() } }
        Thread.startVirtualThread(task)
        try {
            entered.pass()
            assertThrows(TimeoutException::class.java) { c.close(ZERO) }
        } finally { release.countDown() }
        task.get(5, SECONDS)
        eventually { scalar("SELECT count(*) FROM jpgmq.members") == "0" }
        c.close()
        consumer().use { assertTrue(it.poll(ZERO).isEmpty()) }
    }

    @Test fun `a heartbeat waiting for checkout cannot renew after timeout`() {
        val borrowing = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val dispatches = AtomicInteger()
        val pool = object : Intercept(source) {
            override fun getConnection(): Connection {
                if (Thread.currentThread().name == "jpgmq-heartbeat") {
                    borrowing.countDown()
                    resume.pass()
                }
                return super.getConnection()
            }
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if ("SET lease_until" in statement.toString()) dispatches.incrementAndGet()
                return statement.executeQuery()
            }
        }
        val c = Consumer(pool, ConsumerConfig("timer") { sessionTimeout = Duration.ofSeconds(2) })
        c.subscribe(topic, object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                borrowing.pass()
                val closer = FutureTask { assertThrows(TimeoutException::class.java) { c.close(ZERO) } }
                Thread.startVirtualThread(closer)
                closer.get(2, SECONDS)
                resume.countDown()
            }
        })
        try {
            assertThrows(IllegalStateException::class.java) { c.poll(ZERO) }
        } finally {
            resume.countDown()
            c.close()
        }
        assertEquals(0, dispatches.get())
    }

    @Test fun `a second closer timing out cannot cancel the waiting callers ownership check`() {
        val fetched = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val pool = object : Intercept(source) {
            var armed = false
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val result = statement.executeQuery()
                if (armed && "WITH me AS" in statement.toString()) {
                    fetched.countDown()
                    resume.pass()
                }
                return result
            }
        }
        val c = owner(pool)
        val events = mutableListOf<String>()
        c.subscribe(topic, object : ConsumerRebalanceListener {
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) { events.add("lost") }
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { events.add("revoked") }
        })
        c.poll(ZERO)
        pool.armed = true
        val close = FutureTask { c.close() }
        try {
            c.poll(Duration.ofMillis(100))
            fetched.pass()
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            val waiting = Thread.startVirtualThread(close)
            eventually { waiting.state == Thread.State.TIMED_WAITING }
            assertThrows(TimeoutException::class.java) { c.close(ZERO) }
        } finally { resume.countDown() }
        close.get(5, SECONDS)
        assertEquals(listOf("lost"), events)
    }
}
