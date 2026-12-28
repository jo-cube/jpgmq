package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration.ZERO
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class CompactRecoveryTest : RecoveryTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class RecoveryTest : StorageFixture() {
    private fun state() = scalar("SELECT generation||'/'||position FROM jpgmq.assignments WHERE topic_id=${topic.id} AND partition_id=0")

    @Test fun `lost reply after commit or seek is resolved without rewinding later deliveries`() {
        publish(5)
        val faults = LostReplies(source)
        consumer(faults, limit = 1).use { c ->
            val first = c.poll(ZERO)
            val second = c.poll(ZERO)
            faults.loseWrite = true
            c.commit(first)
            assertEquals("2/1", state())
            c.commit(second)
            assertEquals("2/2", state())
            faults.loseWrite = true
            c.seek(TopicPartition(topic, 0), 4)
            assertEquals("5/4", state())
            assertEquals(4L, c.poll(ZERO).single().offset)
        }
    }

    @Test fun `an unchanged seek distinguishes both outcomes even after losing the first recovery reply`() {
        val faults = LostReplies(source)
        consumer(faults).use { c ->
            c.poll(ZERO)
            val ps = subscription.map { TopicPartition(it, 1) }
            fun generations() = db.query("SELECT generation FROM jpgmq.assignments WHERE partition_id=1 ORDER BY topic_id").map(String::toLong)
            val seeks = mutableListOf<() -> Unit>({ c.seekToBeginning(ps) }, { c.seekToEnd(ps) })
            if (!multiple) seeks.add { c.seek(ps.single(), 0) }
            for (seek in seeks) for (store in listOf(false, true)) for (lost in 0..1) {
                val before = generations()
                faults.loseWrite = true
                faults.store = store
                faults.recoveries = lost
                if (store && lost == 0) assertDoesNotThrow { seek() }
                else assertEquals(if (lost == 1) WriteOutcome.UNKNOWN else WriteOutcome.NOT_COMMITTED,
                    assertThrows(CommitException::class.java, seek).outcome)
                val expected = before.map { it + if (store) 3 else 2 }
                assertEquals(expected, generations())
                c.poll(ZERO)
                assertEquals(expected, generations())
                assertTrue(ps.all { c.position(it) == 0L })
            }
        }
    }

    @Test fun `no delivery until a lost recovery reply is settled and the fence can repeat`() {
        publish(2)
        val faults = LostReplies(source)
        consumer(faults, limit = 1).use { c ->
            val a = c.poll(ZERO)
            faults.loseWrite = true
            faults.recoveries = 2
            assertEquals(WriteOutcome.UNKNOWN, assertThrows(CommitException::class.java) { c.commit(a) }.outcome)
            assertEquals("2/1", state())
            assertEquals(WriteOutcome.NOT_COMMITTED, assertThrows(CommitException::class.java) { c.commit() }.outcome)
            assertThrows(IllegalStateException::class.java) { c.seek(TopicPartition(topic, 0), 0) }
            assertEquals(WriteOutcome.UNKNOWN, assertThrows(CommitException::class.java) { c.poll(ZERO) }.outcome)
            assertEquals(1L, c.poll(ZERO).single().offset)
            c.commit()
            assertEquals("2/2", state())
            assertThrows(CommitException::class.java) { c.commit(a) }
        }
    }

    @Test fun `unresolved writes block every retry and close fences late arrivals by leaving`() {
        publish(2)
        val faults = LostReplies(source)
        consumer(faults, limit = 1).use { c ->
            val batch = c.poll(ZERO)
            faults.loseWrite = true
            faults.recoveries = 10
            assertEquals(WriteOutcome.UNKNOWN, assertThrows(CommitException::class.java) { c.commit(batch) }.outcome)
            repeat(8) {
                assertEquals(WriteOutcome.UNKNOWN, assertThrows(CommitException::class.java) { c.poll(ZERO) }.outcome)
                assertEquals(WriteOutcome.NOT_COMMITTED, assertThrows(CommitException::class.java) { c.commit() }.outcome)
                assertThrows(IllegalStateException::class.java) { c.seekToEnd(TopicPartition(topic, 0)) }
            }
        }
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
        consumer().use { assertEquals(1L, it.poll(ZERO).single().offset) }
    }

    @Test fun `the same member after a round trip through another owner is no evidence`() {
        publish()
        val faults = LostReplies(source)
        consumer(faults).use { c ->
            val a = c.poll(ZERO)
            faults.loseWrite = true
            faults.beforeRecovery = {
                consumer().use { b -> b.poll(ZERO) }
                // Force a round trip for the particular partition, too.
                db.execute("UPDATE jpgmq.assignments SET generation=generation+2 WHERE partition_id=0")
            }
            assertEquals(WriteOutcome.UNKNOWN, assertThrows(CommitException::class.java) { c.commit(a) }.outcome)
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `one retained partition proves the whole commit when a second was taken`() {
        publish()
        publish(p = 3)
        val faults = LostReplies(source)
        consumer(faults).use { a ->
            consumer().use { b ->
                val batch = a.poll(ZERO)
                faults.loseWrite = true
                faults.beforeRecovery = {
                    assertTrue(b.poll(ZERO).isEmpty())
                    db.execute("UPDATE jpgmq.assignments SET generation=generation+1,member_id=next_member_id," +
                        "next_member_id=NULL WHERE next_member_id IS NOT NULL")
                }
                a.commit(batch)
                assertEquals("2/1", state())
                assertThrows(CommitException::class.java) { a.commit(batch) }
            }
        }
    }

    @Test fun `a disconnected commit or seek arriving after recovery cannot overwrite K`() {
        publish(4)
        for (kind in listOf("commit", "offset", "begin", "end")) {
            val faults = Delayed(source)
            consumer(faults, "g-$kind", 1).use { c ->
                val a = c.poll(ZERO)
                faults.delay = "FROM held h,valid v"
                val failure = delayed(faults) {
                    when (kind) {
                        "commit" -> c.commit(a)
                        "offset" -> c.seek(TopicPartition(topic, 0), 3)
                        "begin" -> c.seekToBeginning(c.assignment())
                        "end" -> c.seekToEnd(c.assignment())
                    }
                }
                assertEquals(WriteOutcome.NOT_COMMITTED, failure.outcome)
                assertEquals("0", scalar("SELECT coalesce(sum(restarts),0) FROM jpgmq.assignments"))
                assertThrows(CommitException::class.java) { c.commit(a) }
                assertEquals(0L, c.poll(ZERO).single().offset)
                c.commit()
            }
        }
    }

    @Test fun `first recovery can arrive after a second and new work`() {
        publish(3)
        val replies = LostReplies(source)
        val faults = Delayed(replies)
        consumer(faults, limit = 1).use { c ->
            val a = c.poll(ZERO)
            replies.loseWrite = true
            faults.delay = "SET generation=h.g+1"
            delayed(faults, beforeRelease = {
                assertEquals(1L, c.poll(ZERO).single().offset)
                c.commit()
                assertEquals("2/2", state())
            }) { c.commit(a) }
            assertEquals("2/2", state())
            assertEquals(2L, c.poll(ZERO).single().offset)
        }
    }

    private fun delayed(faults: Delayed, beforeRelease: () -> Unit = {}, action: () -> Unit): CommitException =
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(1717)") }
            val sent = FutureTask { assertThrows(CommitException::class.java) { action() } }
            Thread.startVirtualThread(sent)
            val failure = try {
                waitForBlocker(gate)
                sent.get(6, SECONDS).also {
                    assertEquals("1", scalar("SELECT count(*) FROM pg_locks WHERE pid=${faults.pid} AND NOT granted"))
                    beforeRelease()
                }
            } finally { gate.commit() }
            eventually { scalar("SELECT count(*) FROM pg_stat_activity WHERE pid=${faults.pid}") == "0" }
            failure
        }
}

internal class LostReplies(source: DataSource) : Intercept(source) {
    var loseWrite = false
    var store = true
    var recoveries = 0
    var beforeRecovery = {}
    override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
        val sql = statement.toString()
        if (loseWrite && "FROM held h,valid v" in sql) {
            loseWrite = false
            if (store) statement.executeQuery().close()
            throw SQLException("Lost write reply", "08006")
        }
        if ("SET generation=" in sql) {
            beforeRecovery()
            if (recoveries > 0) {
                recoveries--
                statement.executeQuery().close()
                throw SQLException("Lost recovery reply", "08006")
            }
        }
        return statement.executeQuery()
    }
}

// Delay the actual statement before row locking. A table SHARE lock would
// also stop the recovery UPDATE. Keep the original parameter order and plan dependency.
private class Delayed(private val source: DataSource) : DataSource by source {
    var delay: String? = null
    @Volatile var pid = 0

    override fun getConnection(): Connection {
        val c = source.connection
        return object : Connection by c {
            override fun prepareStatement(sql: String): PreparedStatement {
                if (delay?.let { it in sql } == true) {
                    delay = null
                    pid = c.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { r -> r.next(); r.getInt(1) } }
                    c.setNetworkTimeout(Runnable::run, 800)
                    return c.prepareStatement(sql.replace("SELECT * FROM ROWS FROM", "SELECT w.* FROM " +
                        "(SELECT pg_advisory_xact_lock_shared(1717)) barrier CROSS JOIN ROWS FROM"))
                }
                return c.prepareStatement(sql)
            }
        }
    }
}
