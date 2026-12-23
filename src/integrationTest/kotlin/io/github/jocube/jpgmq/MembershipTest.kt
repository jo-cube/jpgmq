package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class CompactMembershipTest : MembershipTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class MembershipTest : StorageFixture() {
    private fun group(reset: AutoOffsetReset = AutoOffsetReset.LATEST) =
        Membership(source, ConsumerConfig("workers") { autoOffsetReset = reset }, subscription)

    private fun owned(m: Member) = scalar("SELECT count(*) FROM jpgmq.assignments WHERE topic_id=${topic.id} AND member_id='${m.id}'").toInt()

    @Test fun `joins skip held assignments then balance and fence even when nobody owns them`() {
        val g = group()
        val a = g.join()
        assertEquals(4, owned(a))
        val b = source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM jpgmq.assignments WHERE topic_id=${topic.id} AND partition_id>=2 FOR UPDATE") }
            g.join().also {
                assertEquals(0, owned(it))
                assertEquals("t", scalar("SELECT bool_and(rebalance) FROM jpgmq.members"))
                gate.rollback()
            }
        }
        fun release() {
            val offers = db.query("SELECT partition_id FROM jpgmq.assignments WHERE topic_id=${topic.id} AND next_member_id IS NOT NULL")
            if (offers.isNotEmpty()) g.release(a, offers.associate { TopicPartition(topic, it.toInt()) to 1L })
        }
        g.rebalance()
        release()
        assertEquals(2, owned(b))
        val c = g.join()
        release()
        g.release(b, (0..3).associate { TopicPartition(topic, it) to 2L }.filterKeys { key ->
            scalar("SELECT (next_member_id IS NOT NULL) FROM jpgmq.assignments WHERE topic_id=${topic.id} AND partition_id=${key.partition}") == "t"
        })
        assertEquals(listOf(1, 1, 2), listOf(a, b, c).map(::owned).sorted())
        g.rebalance(c)
        assertEquals(0, owned(c))
        assertFalse(g.heartbeat(c, System.nanoTime() + SECONDS.toNanos(45)))
        g.rebalance(b)
        val before = db.query("SELECT generation+1 FROM jpgmq.assignments WHERE topic_id=${topic.id} ORDER BY partition_id")
        g.rebalance(a)
        assertEquals(before, db.query("SELECT generation FROM jpgmq.assignments WHERE topic_id=${topic.id} AND member_id IS NULL ORDER BY partition_id"))
        assertEquals("4", scalar("SELECT count(*) FROM jpgmq.consumer_lag WHERE topic='events' AND lease_until IS NULL"))
    }

    @Test fun `latest is saved before delivery and earliest starts at retained history`() {
        fun write() = publish()
        write()
        group().join()
        write()
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
        val b = group(AutoOffsetReset.EARLIEST).join()
        assertEquals(4, owned(b))
        if (topic.compacted) {
            rotate()
            maintain(source)
        } else db.execute("DELETE FROM jpgmq.log_${topic.id} WHERE base_offset=0")
        Membership(source, ConsumerConfig("new") { autoOffsetReset = AutoOffsetReset.EARLIEST }, subscription).join()
        assertEquals(if (topic.compacted) listOf("0", "1") else listOf("1", "1"),
            db.query("SELECT position FROM jpgmq.consumer_lag WHERE topic='${topic.config.name}' AND partition=0 ORDER BY position"))
    }

    @Test fun `heartbeat queued before expiry cannot revive the member after the lock`() {
        val g = group()
        val a = g.join()
        assertTrue(g.heartbeat(a, System.nanoTime() + SECONDS.toNanos(45)))
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("UPDATE jpgmq.members SET lease_until='-infinity'") }
            Executors.newVirtualThreadPerTaskExecutor().use {
                val late = it.submit<Boolean> { g.heartbeat(a, System.nanoTime() + SECONDS.toNanos(45)) }
                try { waitForBlocker(gate) } finally { gate.commit() }
                assertFalse(late.get(5, SECONDS))
            }
        }
        val b = g.join()
        g.rebalance(a)
        assertEquals(4, owned(b))
        assertEquals("2", scalar("SELECT min(generation) FROM jpgmq.assignments"))
    }

    @Test fun `heartbeat checkout time cannot extend a stopped pollers budget`() {
        val entered = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val pool = object : DataSource by source {
            var delay = false
            override fun getConnection(): Connection {
                if (delay) {
                    entered.countDown()
                    proceed.pass()
                }
                return source.connection
            }
        }
        val config = ConsumerConfig("workers") { maxPollInterval = Duration.ofSeconds(2) }
        val state = Consumption(pool, config, subscription)
        state.fetch()
        val original = scalar("SELECT lease_until FROM jpgmq.members")
        pool.delay = true
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val beat = tasks.submit { state.heartbeat() }
            try {
                entered.pass()
                eventually { scalar("SELECT lease_until < clock_timestamp() + interval '1 second' FROM jpgmq.members") == "t" }
            } finally { proceed.countDown() }
            beat.get(5, SECONDS)
        }
        assertEquals("t", scalar("SELECT lease_until <= '$original'::timestamptz + interval '200 ms' FROM jpgmq.members"))
        state.leave()
    }

    @Test fun `concurrent first joins with more members than partitions`() {
        val g = group()
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val members = List(6) { tasks.submit<Member> { g.join() } }.map { it.get(10, SECONDS) }
            val planned = members.map { member ->
                scalar("SELECT count(*) FROM jpgmq.assignments WHERE topic_id=${topic.id} AND coalesce(next_member_id,member_id)='${member.id}'").toInt()
            }
            assertEquals(listOf(0, 0, 1, 1, 1, 1), planned.sorted())
        }
    }
}
