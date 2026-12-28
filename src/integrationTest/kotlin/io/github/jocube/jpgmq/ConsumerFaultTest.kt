package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

internal class CompactConsumerFaultTest : ConsumerFaultTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class ConsumerFaultTest : StorageFixture() {
    @Test fun `max poll expires despite a running heartbeat and a new identity rejoins`() {
        publish()
        val pool = StatementBarrier(source, "SET lease_until")
        val config = ConsumerConfig("stopped") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollInterval = Duration.ofMillis(750)
        }
        Consumer(pool, config).use { c ->
            c.subscribe(subscription)
            pool.armed.set(true)
            val a = c.poll(ZERO)
            val old = scalar("SELECT member_id FROM jpgmq.members")
            try {
                pool.entered.pass()
                eventually { scalar("SELECT lease_until<=clock_timestamp() FROM jpgmq.members") == "t" }
            } finally { pool.release.countDown() }
            consumer(group = "stopped").use { b ->
                assertEquals(1, b.poll(ZERO).size)
                assertThrows(CommitException::class.java) { c.commit(a) }
            }
            assertEquals(0L, c.poll(ZERO).single().offset)
            assertNotEquals(old, scalar("SELECT member_id FROM jpgmq.members"))
        }
    }

    @Test fun `termination at each JDBC boundary while closing drains the loan and never skips progress`() {
        publish()
        for ((index, phase) in listOf(
            "INSERT INTO jpgmq.members", "WITH me AS", "SET position=h.target", "SET generation=h.g+1",
            "SELECT pg_catalog.pg_current_xact_id()", "SET lease_until", "DELETE FROM jpgmq.members",
        ).withIndex()) {
            val pool = StatementBarrier(source, phase)
            val name = "fault-$index"
            val config = ConsumerConfig(name) {
                autoOffsetReset = AutoOffsetReset.EARLIEST
                sessionTimeout = Duration.ofMillis(1500)
            }
            val c = Consumer(pool, config)
            c.subscribe(subscription)
            val batch = if (index == 0) null else c.poll(ZERO)
            val action = FutureTask {
                runCatching {
                    when (index) {
                        0, 1 -> c.poll(ZERO)
                        2, 3 -> c.commit(batch!!)
                        4 -> c.commit(batch!!) { fail<Unit>("block should not run") }
                        5 -> pool.entered.pass()
                        else -> c.close()
                    }
                }
            }
            pool.armed.set(true)
            Thread.startVirtualThread(action)
            try {
                pool.entered.pass()
                assertThrows(TimeoutException::class.java) { c.close(ZERO) }
                assertEquals("t", scalar("SELECT pg_terminate_backend(${pool.pid}, 2000)"))
            } finally {
                pool.release.countDown()
                val result = action.get(8, SECONDS)
                if (index != 5) assertTrue(result.isFailure, phase)
                val shutdown = runCatching { c.close() }
                if (index == 6) assertTrue(shutdown.isFailure) else shutdown.getOrThrow()
            }
            source.assertReleased()
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            consumer(group = name).use { replacement ->
                assertEquals(if (index == 3) 0 else 1, replacement.poll(ZERO).size, phase)
            }
        }
    }

    @Test fun `maintenance loses a connection while closing and a replacement finishes the step`() {
        publish()
        due()
        val pool = StatementBarrier(source, "CALL jpgmq.maintain")
        pool.armed.set(true)
        val handle = Maintenance(pool)
        try {
            pool.entered.pass()
            assertThrows(TimeoutException::class.java) { handle.close(ZERO) }
            assertEquals("t", scalar("SELECT pg_terminate_backend(${pool.pid}, 2000)"))
        } finally {
            pool.release.countDown()
            handle.close()
        }
        assertEquals(topic.id, maintain(source))
        assertEquals("1", scalar("SELECT write_segment FROM jpgmq.topics"))
        source.assertReleased()
    }

    @Test fun `an acknowledgement and heartbeat never wait for cleanup or each other`() {
        publish()
        val g = Membership(source, ConsumerConfig("locks") { autoOffsetReset = AutoOffsetReset.EARLIEST }, subscription)
        val member = g.join()
        val change = Change(member, listOf(Move(TopicPartition(topic, 0), 1, 0, 1)))
        due()
        source.connection.use { c ->
            c.autoCommit = false
            assertTrue(change.apply(c))
            assertTrue(g.heartbeat(member, System.nanoTime() + SECONDS.toNanos(45)))
            assertEquals(topic.id, maintain(source))
            c.rollback()
            c.createStatement().use {
                it.execute("SELECT FROM jpgmq.members FOR UPDATE")
                it.execute(MANUAL_PASS)
            }
            source.borrow { assertTrue(change.apply(it)) }
            c.rollback()
        }
    }


}

private class StatementBarrier(private val source: DataSource, private val phase: String) : DataSource by source {
    val entered = CountDownLatch(1)
    val release = CountDownLatch(1)
    val armed = AtomicBoolean()
    var pid = 0

    override fun getConnection(): Connection {
        val c = source.connection
        return object : Connection by c {
            override fun prepareStatement(sql: String): PreparedStatement {
                val s = c.prepareStatement(sql)
                if (phase == "SET generation=h.g+1" && "SET position=h.target" in sql && armed.get()) {
                    return object : PreparedStatement by s {
                        override fun executeQuery(): java.sql.ResultSet {
                            s.executeQuery().close()
                            throw SQLException("lost acknowledgement", "08006")
                        }
                    }
                }
                if (phase !in sql || !armed.compareAndSet(true, false)) return s
                pid = c.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { r -> r.next(); r.getInt(1) } }
                entered.countDown()
                release.pass()
                return s
            }
        }
    }
}

internal open class TimeBasedTruncateTest : StorageFixture() {
    @Test fun `old snapshot during truncate sees explicit expiry instead of a false empty read`() {
        publish()
        val g = Membership(source, ConsumerConfig("snapshot") { autoOffsetReset = AutoOffsetReset.EARLIEST }, subscription)
        val m = g.join()
        rotate()
        expire(0)
        source.connection.use { c ->
            // Fix the old snapshot without opening the leaf. The production query
            // normally acquires ACCESS SHARE when planning, so emulate the earlier
            // snapshot with a repeatable-read diagnostic transaction.
            c.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            c.autoCommit = false
            c.createStatement().use { it.execute("SELECT * FROM jpgmq.heads") }
            assertEquals(topic.id, maintain(source))
            val diagnostic = object : Connection by c {
                override fun prepareStatement(sql: String): PreparedStatement =
                    c.prepareStatement(sql.replace("pg_catalog.current_setting('transaction_isolation')='read committed'", "true"))
            }
            val page = readPage(diagnostic, m, "snapshot", emptyMap(), ReadGroup(subscription, true), 500, MIB)!!
            assertEquals(0L, page.expired!!.from)
            assertEquals(1L, page.expired!!.until)
            c.rollback()
        }
    }
}
