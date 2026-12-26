package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.Executors
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS

internal class HandoverTest : StorageFixture() {
    private val last get() = TopicPartition(topic, 3)
    private fun waiting() = scalar("SELECT count(*) FROM jpgmq.consumer_lag WHERE next_member_id IS NOT NULL").toInt()
    private fun generation() = scalar("SELECT generation FROM jpgmq.assignments WHERE partition_id=3").toLong()

    @Test fun `a join during effects lets the entire transaction finish before transfer`() {
        db.execute("CREATE TABLE work(n int)")
        publish(p = 0)
        publish(p = 3)
        consumer().use { holder ->
            val batch = holder.poll(ZERO)
            consumer().use { next ->
                holder.commit(batch) { connection ->
                    connection.createStatement().use { it.execute("INSERT INTO work VALUES(1)") }
                    assertTrue(next.poll(ZERO).isEmpty())
                    assertEquals(2, waiting())
                    assertEquals(1, generation())
                }
                assertEquals("1", scalar("SELECT n FROM work"))
                assertEquals(2, waiting())
                assertTrue(last in holder.assignment())
                holder.poll(ZERO)
                assertEquals(0, waiting())
                assertEquals(2, generation())
                assertFalse(last in holder.assignment())
                assertTrue(next.poll(ZERO).isEmpty())
                assertTrue(last in next.assignment())
            }
        }
    }

    @Test fun `a hung read that missed the announcement cannot hand off its stale suffix`() {
        publish(3, p = 3)
        val pool = FetchGate(source)
        consumer(pool).use { holder ->
            val poll = FutureTask { runCatching { holder.poll(ZERO) } }
            Thread.startVirtualThread(poll)
            consumer().use { next ->
                try {
                    pool.entered.pass()
                    next.poll(ZERO)
                    assertEquals(2, waiting())
                    holder.wakeup()
                    assertInstanceOf(WakeupException::class.java, poll.get(3, SECONDS).exceptionOrNull())
                } finally { pool.proceed.countDown() }
                assertTrue(holder.poll(ZERO).isEmpty())
                assertEquals(3, next.poll(ZERO).size)
            }
        }
    }

    @Test fun `a commit notices even an untouched partition and preserves unrelated buffered work`() {
        publish(3, 0)
        publish(3, 3)
        val pool = Intercept(source)
        consumer(pool, limit = 1).use { c ->
            val first = c.poll(ZERO)
            consumer().use { other ->
                other.poll(ZERO)
                pool.calls.set(0)
                c.commit(first)
                assertEquals(1, pool.calls.get())
                val kept = c.poll(ZERO).single()
                assertEquals(1L, kept.offset)
                assertEquals(0, kept.partition)
                assertSame(topic, kept.topic)
                assertEquals(2, pool.calls.get())
                assertEquals(3, other.poll(ZERO).size)
            }
        }
    }

    @Test fun `two outstanding batches delay release but no further work is delivered`() {
        publish(4, p = 3)
        consumer(limit = 1).use { c ->
            val one = c.poll(ZERO)
            val two = c.poll(ZERO)
            consumer().use { other ->
                other.poll(ZERO)
                c.commit(one)
                assertEquals(2, waiting())
                assertTrue(c.poll(ZERO).isEmpty())
                assertTrue(other.poll(ZERO).isEmpty())
                c.commit(two) {}
                assertTrue(c.poll(ZERO).isEmpty())
                assertEquals(listOf(2L, 3L), other.poll(ZERO).map { it.offset })
            }
        }
    }

    @Test fun `a polling holder that never acknowledges loses the partition at the notice deadline`() {
        var now = 0L
        val config = ConsumerConfig("workers") { autoOffsetReset = AutoOffsetReset.EARLIEST }
        val holder = Consumption(source, config, listOf(topic)) { now }
        publish(p = 3)
        try {
            holder.fetch()
            val original = holder.deliver()
            consumer().use { other ->
                other.poll(ZERO)
                now = config.maxPollInterval.toNanos() * 3
                holder.fetch()
                assertTrue(holder.deliver().isEmpty())
                now += config.maxPollInterval.toNanos() - 1
                holder.fetch()
                assertEquals(1, waiting())
                now++
                holder.fetch()
                assertEquals(0, waiting())
                assertEquals(0L, other.poll(ZERO).single().offset)
                assertThrows(CommitException::class.java) { holder.commit(original) }
            }
        } finally { holder.leave() }
    }

    @Test fun `both outcomes of a lost release reply settle before the holder fetches again`() {
        for (stored in listOf(false, true)) {
            val name = "release-$stored"
            publish(p = 3)
            val pool = object : Intercept(source) {
                var armed = true
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    if (armed && "SET member_id=coalesce" in statement.toString()) {
                        armed = false
                        if (stored) statement.executeQuery().close()
                        throw SQLException("Lost release reply", "08006")
                    }
                    return statement.executeQuery()
                }
            }
            consumer(pool, name).use { holder ->
                val batch = holder.poll(ZERO)
                consumer(group = name).use { next ->
                    next.poll(ZERO)
                    holder.commit(batch)
                    assertTrue(pool.armed)
                    assertEquals(2, waiting())
                    assertTrue(holder.poll(ZERO).isEmpty())
                    assertFalse(pool.armed)
                    assertEquals(0, waiting())
                    publish(p = 3)
                    assertEquals(batch.size.toLong(), next.poll(ZERO).single().offset)
                }
            }
        }
    }

    @Test fun `a late release cannot move a returned partition or satisfy a new request`() {
        val g = Membership(source, ConsumerConfig("g"), listOf(topic))
        val holder = g.join()
        val next = g.join()
        val old = mapOf(last to 1L)
        g.release(holder, old)
        g.rebalance(next)
        assertEquals(3, generation())
        g.join()
        assertEquals(2, waiting())
        g.release(holder, old)
        assertEquals(3, generation())
        assertEquals(2, waiting())
    }

    @Test fun `a successor seek cannot revive an old batch after return`() {
        publish(2, p = 3)
        consumer().use { holder ->
            val old = holder.poll(ZERO)
            consumer().use { next ->
                next.poll(ZERO)
                holder.commit(old)
                holder.poll(ZERO)
                next.poll(ZERO)
                next.seek(last, 0)
            }
            assertEquals(2, holder.poll(ZERO).size)
            holder.commit(old)
            assertEquals("0", scalar("SELECT position FROM jpgmq.assignments WHERE partition_id=3"))
            assertThrows(CommitException::class.java) { holder.commit(old) { fail<Unit>("stale effects") } }
        }
    }

    @Test fun `two joins withdrawal successor death and holder death preserve the fence`() {
        val group = Membership(source, ConsumerConfig("workers"), listOf(topic))
        val first = group.join()
        val second = group.join()
        val third = group.join()
        assertTrue(waiting() in 2..3)
        group.rebalance(third)
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id='${second.id}'")
        group.rebalance()
        assertEquals(0, waiting())
        assertEquals(1, generation())
        val successor = group.join()
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id='${first.id}'")
        group.rebalance()
        assertEquals(2, generation())
        assertEquals("4", scalar("SELECT count(*) FROM jpgmq.assignments WHERE member_id='${successor.id}'"))
    }

    @Test fun `rebuild bounds and restart count follow an announced partition`() {
        topic = create(TopicConfig("prices", 4) { cleanupPolicy = CleanupPolicy.COMPACT })
        publish(3, p = 3)
        consumer(limit = 1).use { holder ->
            holder.poll(ZERO)
            holder.seekToBeginning(last) {}
            val first = holder.poll(ZERO)
            consumer().use { next ->
                next.poll(ZERO)
                holder.commit(first)
                holder.poll(ZERO)
                val batch = next.poll(ZERO)
                assertEquals(listOf(1L, 2L), batch.map { it.offset })
                assertFalse(next.isCaughtUp(last))
                next.commit(batch)
                assertTrue(next.isCaughtUp(last))
                assertEquals("0/3/1", scalar("SELECT start_floor||'/'||start_target||'/'||restarts " +
                    "FROM jpgmq.consumer_lag WHERE topic='prices' AND partition=3"))
            }
        }
    }

    @Test fun `opposite subscription orders under concurrent publish join commit and leave do not deadlock`() {
        val other = create(TopicConfig("other", 4) { cleanupPolicy = CleanupPolicy.COMPACT_DELETE })
        val gate = java.util.concurrent.CyclicBarrier(5)
        val topics = listOf(topic, other)
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val jobs = List(5) { n ->
                tasks.submit {
                    gate.await(5, SECONDS)
                    if (n == 0) Publisher(source).use { publisher ->
                        repeat(12) {
                            publisher.publish(PublishRecord(topic, null, byteArrayOf(1), partition = it % 4))
                            publisher.publish(PublishRecord(other, byteArrayOf(it.toByte()), byteArrayOf(2)))
                        }
                    } else repeat(3) {
                        Consumer(source, ConsumerConfig("workers") { autoOffsetReset = AutoOffsetReset.EARLIEST }).use { c ->
                            c.subscribe(if (n % 2 == 0) topics else topics.reversed())
                            repeat(4) { c.commit(c.poll(ZERO)) }
                        }
                    }
                }
            }
            jobs.forEach { it.get(20, SECONDS) }
        }
        Consumer(source, ConsumerConfig("workers")).use { c ->
            c.subscribe(topics)
            repeat(4) { c.commit(c.poll(Duration.ZERO)) }
        }
        assertEquals("24", scalar("SELECT sum(position) FROM jpgmq.assignments"))
    }
}
