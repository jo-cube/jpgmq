package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration.ZERO
import java.time.Instant
import javax.sql.DataSource

internal class CompactServerChangeTest : ServerChangeTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class ServerChangeTest : StorageFixture() {
    private val first get() = TopicPartition(topic, 0)
    private val config = ConsumerConfig("workers") {
        automaticCleanup = false
        autoOffsetReset = AutoOffsetReset.EARLIEST
    }

    private fun changeServer() = db.execute("UPDATE jpgmq.members SET server_started='-infinity'")
    private fun saved() = scalar("SELECT position FROM jpgmq.assignments WHERE partition_id=0")
    private fun rejected(write: () -> Unit) {
        assertEquals(WriteOutcome.NOT_COMMITTED, assertThrows(CommitException::class.java) { write() }.outcome)
    }

    private val events = mutableListOf<String>()
    private val listener = object : ConsumerRebalanceListener {
        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) { events.add("assigned") }
        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { events.add("revoked") }
        override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
            assertEquals((0..3).toSet(), partitions.map { it.partition }.toSet())
            events.add("lost")
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `poll loses the old assignment before replay even with a paused suffix`(pause: Boolean) {
        publish(3)
        Consumer(source, ConsumerConfig("workers") {
            automaticCleanup = false
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = if (pause) 1 else 3
        }).use { c ->
            c.subscribe(topic, listener)
            val old = c.poll(ZERO)
            if (pause) c.pause(listOf(first))
            changeServer()
            val replay = c.poll(ZERO)
            assertEquals(listOf("assigned", "lost", "assigned"), events)
            assertTrue(c.paused().isEmpty())
            assertEquals(0L, replay.first().offset)
            rejected { c.commit(old) }
            assertEquals("0", saved())
        }
    }

    @Test fun `a local page can drain but cannot acknowledge a replacement`() {
        publish(3)
        val pool = Intercept(source)
        consumer(pool, limit = 1).use { c ->
            c.commit(c.poll(ZERO))
            changeServer()
            pool.calls.set(0)
            val suffix = c.poll(ZERO)
            assertEquals(1L, suffix.single().offset)
            assertEquals(0, pool.calls.get())
            rejected { c.commit(suffix) }
            assertEquals("1", saved())
            assertEquals(1L, c.poll(ZERO).single().offset)
            c.commit()
            assertEquals("2", saved())
        }
    }

    @ParameterizedTest @ValueSource(strings = ["all", "batch", "effects", "seek", "begin", "end", "clear"])
    fun `pending deliveries cannot move progress or run blocks on another server`(operation: String) {
        publish(2)
        consumer().use { c ->
            val batch = c.poll(ZERO)
            changeServer()
            rejected {
                when (operation) {
                    "all" -> c.commit()
                    "batch" -> c.commit(batch)
                    "effects" -> c.commit(batch) { fail<Unit>("stale effects") }
                    "seek" -> c.seek(first, 1)
                    "begin" -> c.seekToBeginning(first)
                    "end" -> c.seekToEnd(c.assignment())
                    "clear" -> c.seekToBeginning(c.assignment()) { fail<Unit>("stale clear") }
                }
            }
            assertEquals("0", saved())
            assertEquals(listOf(0L, 1L), c.poll(ZERO).map { it.offset })
            c.commit()
            assertEquals("2", saved())
        }
    }

    @Test fun `final validation rolls back effects if membership changes inside the block`() {
        db.execute("CREATE TABLE effect(n int)")
        publish()
        consumer().use { c ->
            val batch = c.poll(ZERO)
            rejected {
                c.commit(batch) { tx ->
                    tx.createStatement().use { it.execute("INSERT INTO effect VALUES(1)") }
                    changeServer()
                }
            }
            assertEquals("0", scalar("SELECT count(*) FROM effect"))
            assertEquals("0", saved())
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `after a lost reply neither a matching target nor the old position proves the outcome`(matched: Boolean) {
        publish(2)
        val pool = LostReplies(source)
        Consumer(pool, config).use { c ->
            c.subscribe(topic, listener)
            val batch = c.poll(ZERO)
            pool.loseWrite = true
            pool.beforeRecovery = {
                changeServer()
                if (!matched) db.execute("UPDATE jpgmq.assignments SET position=0")
            }
            assertEquals(WriteOutcome.UNKNOWN, assertThrows(CommitException::class.java) { c.commit(batch) }.outcome)
            assertEquals("1", scalar("SELECT generation FROM jpgmq.assignments WHERE partition_id=0"))
            assertEquals(if (matched) 0 else 2, c.poll(ZERO).size)
            assertEquals(listOf("assigned", "lost", "assigned"), events)
        }
    }

    @Test fun `a heartbeat cannot extend an old lease`() {
        val group = Membership(source, config, subscription)
        val member = group.join()
        changeServer()
        val before = scalar("SELECT lease_until FROM jpgmq.members")
        assertFalse(group.heartbeat(member, System.nanoTime() + config.sessionTimeout.toNanos()))
        assertEquals(before, scalar("SELECT lease_until FROM jpgmq.members"))
    }

    @Test fun `no delayed handover can install the old successor`() {
        val group = Membership(source, config, subscription)
        val owner = group.join()
        group.join()
        changeServer()
        group.release(owner, mapOf(TopicPartition(topic, 3) to 1L))
        assertEquals("2", scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL"))
    }

    @Test fun `first join removes every old member without waiting for the lease or handover`() {
        val group = Membership(source, config, subscription)
        repeat(2) { group.join() }
        changeServer()
        val joined = group.join()
        assertEquals(listOf(joined.id.toString()), db.query("SELECT member_id FROM jpgmq.members"))
        assertEquals("4", scalar("SELECT count(*) FROM jpgmq.assignments WHERE member_id='${joined.id}' AND next_member_id IS NULL"))
    }

    @Test fun `close reports loss instead of inviting a last commit`() {
        publish()
        Consumer(source, config).use { c ->
            c.subscribe(topic, listener)
            c.poll(ZERO)
            changeServer()
        }
        assertEquals(listOf("assigned", "lost"), events)
        assertEquals("0", saved())
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
    }

    @Test fun `a surviving LATEST consumer never samples the head again if the join itself was lost`() {
        publish()
        Consumer(source, ConsumerConfig("workers") { automaticCleanup = false }).use { c ->
            c.subscribe(topic, listener)
            assertTrue(c.poll(ZERO).isEmpty())
            publish()
            val old = c.poll(ZERO)
            db.execute("TRUNCATE jpgmq.members, jpgmq.assignments, jpgmq.groups")
            assertEquals(listOf(0L, 1L), c.poll(ZERO).map { it.offset })
            assertEquals(listOf("assigned", "lost", "assigned"), events)
            rejected { c.commit(old) }
        }
    }

    private inner class ChangedServer : DataSource by source {
        var standby = false
        var churn = false
        override fun getConnection(): Connection {
            val c = source.connection
            return object : Connection by c {
                override fun prepareStatement(sql: String): PreparedStatement = c.prepareStatement(when {
                    standby -> sql.replace("pg_catalog.pg_is_in_recovery()", "true")
                    churn -> sql.replace("m.server_started=pg_catalog.pg_postmaster_start_time()", "false")
                    else -> sql
                })
            }
        }
    }

    @Test fun `repeated membership changes can be retried on the same consumer`() {
        val pool = ChangedServer()
        publish()
        consumer(pool).use { c ->
            pool.churn = true
            val failure = assertThrows(SQLException::class.java) { c.poll(ZERO) }
            assertTrue("repeatedly" in failure.message!!)
            pool.churn = false
            assertEquals(0L, c.poll(ZERO).single().offset)
        }
    }

    @ParameterizedTest @ValueSource(strings = ["beginning", "end", "time"])
    fun `standby offset queries can be retried on the primary`(query: String) {
        val pool = ChangedServer()
        consumer(pool).use { c ->
            fun lookup() = when (query) {
                "beginning" -> c.beginningOffsets(listOf(first))
                "end" -> c.endOffsets(listOf(first))
                else -> c.offsetsForTimes(mapOf(first to Instant.EPOCH))
            }
            pool.standby = true
            val failure = assertThrows(SQLException::class.java) { lookup() }
            assertTrue("standby" in failure.message!!)
            pool.standby = false
            assertEquals(setOf(first), lookup().keys)
        }
    }

    @Test fun `a standby cannot retire the membership on the primary`() {
        val pool = ChangedServer()
        publish()
        Consumer(pool, config).use { c ->
            c.subscribe(topic, listener)
            val batch = c.poll(ZERO)
            changeServer()
            pool.standby = true
            val failure = assertThrows(SQLException::class.java) { c.poll(ZERO) }
            assertTrue("primary" in failure.message!!)
            pool.standby = false
            db.execute("UPDATE jpgmq.members SET server_started=pg_postmaster_start_time()")
            c.commit(batch)
            assertEquals("1", saved())
            assertEquals(listOf("assigned"), events)
        }
    }
}
