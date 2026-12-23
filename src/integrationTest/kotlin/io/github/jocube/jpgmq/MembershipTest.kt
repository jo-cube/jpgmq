package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class MembershipTest : StorageFixture() {
    private fun group(reset: AutoOffsetReset = AutoOffsetReset.LATEST) =
        Membership(source, ConsumerConfig("workers", reset), topic)

    private fun owned(m: Member) = scalar("SELECT count(*) FROM jpgmq.assignments WHERE member_id='${m.id}'").toInt()

    @Test fun `joins skip held assignments then balance and fence even when nobody owns them`() {
        val g = group()
        val a = g.join()
        assertEquals(4, owned(a))
        val b = source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM jpgmq.assignments WHERE partition_id>=2 FOR UPDATE") }
            g.join().also {
                assertEquals(0, owned(it))
                assertEquals("t", scalar("SELECT bool_and(rebalance) FROM jpgmq.members"))
                gate.rollback()
            }
        }
        g.rebalance()
        assertEquals(2, owned(b))
        val c = g.join()
        assertEquals(listOf(1, 1, 2), listOf(a, b, c).map(::owned).sorted())
        g.rebalance(c)
        assertEquals(0, owned(c))
        assertFalse(g.heartbeat(c, 45000))
        g.rebalance(b)
        val before = db.query("SELECT generation+1 FROM jpgmq.assignments ORDER BY partition_id")
        g.rebalance(a)
        assertEquals(before, db.query("SELECT generation FROM jpgmq.assignments WHERE member_id IS NULL ORDER BY partition_id"))
        assertEquals("4", scalar("SELECT count(*) FROM jpgmq.consumer_lag WHERE lease_until IS NULL"))
    }

    @Test fun `latest is saved before delivery and earliest starts at retained history`() {
        fun write() = Publisher(source).use { it.publish(PublishRecord(topic, null, partition = 0)) }
        write()
        group().join()
        write()
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
        val b = group(AutoOffsetReset.EARLIEST).join()
        assertEquals(4, owned(b))
        db.execute("DELETE FROM jpgmq.log_${topic.id} WHERE base_offset=0")
        Membership(source, ConsumerConfig("new", AutoOffsetReset.EARLIEST), topic).join()
        assertEquals(listOf("1", "1"), db.query("SELECT position FROM jpgmq.consumer_lag WHERE partition=0"))
    }

    @Test fun `heartbeat queued before expiry cannot revive the member after the lock`() {
        val g = group()
        val a = g.join()
        assertTrue(g.heartbeat(a, 45000))
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("UPDATE jpgmq.members SET lease_until='-infinity'") }
            Executors.newVirtualThreadPerTaskExecutor().use {
                val late = it.submit<Boolean> { g.heartbeat(a, 45000) }
                try { waitForBlocker(gate) } finally { gate.commit() }
                assertFalse(late.get(5, SECONDS))
            }
        }
        val b = g.join()
        g.rebalance(a)
        assertEquals(4, owned(b))
        assertEquals("2", scalar("SELECT min(generation) FROM jpgmq.assignments"))
    }

    @Test fun `concurrent first joins with more members than partitions`() {
        val g = group()
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val members = List(6) { tasks.submit<Member> { g.join() } }.map { it.get(10, SECONDS) }
            assertEquals(listOf(0, 0, 1, 1, 1, 1), members.map(::owned).sorted())
        }
    }
}
