package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS

internal class PauseTest : CompactFixture() {
    private val first get() = TopicPartition(topic, 0)
    private val last get() = TopicPartition(topic, 3)

    @Test fun `pause in assigned keeps the initial page and every subsequent brake is local`() {
        publish(12)
        publish(12, 3)
        val pool = Intercept(source)
        val options = ConsumerConfig("brake") {
            automaticCleanup = false // Count only foreground statements.
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 1
        }
        Consumer(pool, options).use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    assertEquals(0L, c.position(first))
                    c.pause(listOf(first))
                }
            })
            assertEquals(last, c.poll(ZERO).single().topicPartition)
            pool.calls.set(0)
            repeat(11) {
                c.resume(listOf(first))
                assertEquals(last, c.poll(ZERO).single().topicPartition)
                val row = c.poll(ZERO).single()
                assertEquals(first, row.topicPartition)
                assertEquals(it.toLong(), row.offset)
                c.pause(listOf(first))
            }
            c.resume(listOf(first))
            assertEquals(11L, c.poll(ZERO).single().offset)
            assertEquals(0, pool.calls.get())
        }
    }

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `the paused budget retains small suffixes and refetches an oversize suffix`(fits: Boolean) {
        publish(4, bytes = 400)
        val pool = Intercept(source)
        Consumer(pool, ConsumerConfig("budget") {
            automaticCleanup = false // Count only foreground statements.
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 1
            fetchMaxBytes = if (fits) 2048 else 1024
        }).use { c ->
            c.subscribe(topic)
            assertEquals(0L, c.poll(ZERO).single().offset)
            pool.calls.set(0)
            c.pause(listOf(first))
            val snapshot = c.paused()
            assertEquals(setOf(first), snapshot)
            c.resume(snapshot)
            assertTrue(c.paused().isEmpty())
            assertEquals(setOf(first), snapshot)
            assertEquals(0, pool.calls.get())
            assertEquals(1L, c.poll(ZERO).single().offset)
            assertEquals(2L, c.poll(ZERO).single().offset)
            assertEquals(0, pool.calls.get())
            assertEquals(3L, c.poll(ZERO).single().offset)
            assertEquals(if (fits) 0 else 1, pool.calls.get())
        }
    }

    @Test fun `all paused still see heads and handovers without reading a payload`() {
        val pool = object : Intercept(source) {
            var paused = false
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val rows = statement.executeQuery()
                if (!paused || "WITH me AS" !in statement.toString()) return rows
                return object : ResultSet by rows {
                    override fun next(): Boolean = rows.next().also {
                        if (it) assertNull(rows.getBytes(12), "received paused values")
                    }
                }
            }
        }
        consumer(pool).use { c ->
            c.poll(ZERO)
            c.pause(c.assignment())
            pool.paused = true
            publish(5, 3)
            assertTrue(c.poll(ZERO).isEmpty())
            assertEquals(5L, c.currentLag(last))
            assertEquals(0L, c.position(last))
            consumer().use { other ->
                other.poll(ZERO)
                c.poll(ZERO)
                assertFalse(last in c.paused())
                assertEquals(5, other.poll(ZERO).size)
                assertTrue(other.paused().isEmpty())
                assertThrows(IllegalArgumentException::class.java) { c.resume(listOf(last)) }
            }
            pool.paused = false
            assertEquals(5, c.poll(ZERO).size)
            assertFalse(last in c.paused())
        }
    }

    @Test fun `compacted resume drains its proof locally and detects a later forgotten delete on fetch`() {
        state { deleteRetention = ZERO }
        put(item("a"), item("b"))
        val pool = Intercept(source)
        consumer(pool, limit = 1).use { c ->
            c.poll(ZERO)
            c.commit()
            c.pause(listOf(first))
            put(item("a", null))
            rotate()
            steps(3)
            assertTrue(c.poll(ZERO).isEmpty())
            assertFalse(c.isCaughtUp())
            pool.calls.set(0)
            c.resume(c.paused())
            assertEquals("b", c.poll(ZERO).single().key!!.decodeToString())
            assertEquals(0, pool.calls.get())
            c.commit()
            assertFalse(c.isCaughtUp())
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(3L, gap.until)
            assertEquals(first, gap.topicPartition)
            assertSame(topic, gap.topicPartition.topic)
            assertEquals(0, gap.topicPartition.partition)
            c.seekToBeginning(first)
            assertEquals("b", c.poll(ZERO).single().key!!.decodeToString())
        }
    }

    @Test fun `position saved and lag come from one handoff while boundaries need no subscription`() {
        publish(4)
        val stream = topic
        val p = first
        state()
        put(item("a"), item("a"), item("b"))
        rotate()
        steps(2)
        val pool = Intercept(source)
        Consumer(pool, ConsumerConfig("g") {
            automaticCleanup = false // Count only foreground statements.
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 1
        }).use { c ->
            val both = listOf(first, p, first)
            assertEquals(mapOf(first to 0L, p to 0L), c.beginningOffsets(both))
            assertEquals(mapOf(first to 3L, p to 4L), c.endOffsets(both))
            assertEquals(2, pool.calls.get())
            c.subscribe(listOf(topic, stream))
            assertThrows(IllegalArgumentException::class.java) { c.position(first) }
            assertThrows(IllegalArgumentException::class.java) { c.committed(p) }
            assertThrows(IllegalArgumentException::class.java) { c.currentLag(p) }
            val batch = c.poll(ZERO)
            val r = batch.single()
            pool.calls.set(0)
            assertEquals(r.offset + 1, c.position(r.topicPartition))
            assertEquals(0, c.committed(r.topicPartition))
            assertEquals(3 - c.position(first), c.currentLag(first))
            assertEquals(4 - c.position(p), c.currentLag(p))
            assertEquals(0, pool.calls.get())
            c.commit()
            assertEquals(c.position(r.topicPartition), c.committed(r.topicPartition))
            c.seekToEnd(both)
            assertEquals(3, c.committed(first))
            assertEquals(4, c.position(p))
            assertEquals(0, c.currentLag(first))
        }
    }

    @Test fun `a timed out read cannot publish ahead of a handoff`() {
        val pool = FetchGate(source)
        consumer(pool).use { c ->
            try {
                assertTrue(c.poll(Duration.ofMillis(100)).isEmpty())
                pool.entered.pass()
                assertThrows(IllegalArgumentException::class.java) { c.position(first) }
                assertTrue(c.paused().isEmpty())
            } finally { pool.proceed.countDown() }
            c.poll(ZERO)
            assertEquals(0, c.position(first))
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `pause and resume finish during an abandoned read and respect the observed ownership`(lost: Boolean) {
        val entered = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val pool = object : Intercept(source) {
            var armed = false
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (armed && "WITH me AS" in statement.toString()) {
                    entered.countDown()
                    proceed.pass()
                }
                return statement.executeQuery()
            }
        }
        consumer(pool).use { c ->
            c.poll(ZERO)
            pool.armed = true
            try {
                assertTrue(c.poll(Duration.ofMillis(100)).isEmpty())
                entered.pass()
                if (lost) db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                val task = FutureTask {
                    c.pause(c.assignment())
                    assertEquals(c.assignment(), c.paused())
                    c.resume(c.paused())
                    assertTrue(c.paused().isEmpty())
                    c.pause(listOf(first))
                }
                Thread.startVirtualThread(task)
                task.get(2, SECONDS)
            } finally { proceed.countDown() }
            publish()
            assertEquals(lost, c.poll(ZERO).isNotEmpty())
            assertEquals(!lost, first in c.paused())
        }
    }
}
