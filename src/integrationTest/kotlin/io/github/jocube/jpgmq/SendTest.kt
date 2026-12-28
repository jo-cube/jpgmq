package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.locks.Condition
import java.util.concurrent.locks.ReentrantLock
import kotlin.concurrent.withLock

internal class SendTest : StorageFixture() {
    private fun item(n: Int = 0) = PublishRecord(topic, null, byteArrayOf(n.toByte()), partition = 0)
    private fun waiting(change: PublisherConfig.Options.() -> Unit = {}) = PublisherConfig {
        linger = Duration.ofSeconds(20)
        maxInFlightRequests = 1
        change()
    }

    @Test fun `batching snapshots records and wakes by bytes count or flush`() {
        val probe = Intercept(source)
        Publisher(probe, waiting { batchSize = 130 }).use { p ->
            val bytes = byteArrayOf(1)
            val first = p.send(PublishRecord(topic, null, bytes, partition = 0))
            bytes[0] = 2
            val second = p.send(item(3))
            assertEquals(1L, second.get(6, SECONDS).offset)
            assertEquals(0L, first.get().offset)
            assertEquals("1", scalar("SELECT get_byte(vals[1],0) FROM jpgmq.log_${topic.id}"))
            val large = p.send(PublishRecord(topic, ByteArray(200)))
            large.get(6, SECONDS)
        }
        Publisher(probe, waiting { batchSize = MIB }).use { p ->
            val records = List(MAX_RECORDS) { p.send(PublishRecord(topic, null, null, partition = it % 2)) }
            assertEquals(MAX_RECORDS / 2 - 1L, records.last().get(6, SECONDS).offset)
            val pending = p.send(item())
            val another = create(TopicConfig("other", 1))
            p.send(PublishRecord(another, null))
            p.flush()
            pending.get(6, SECONDS)
        }
        assertEquals(5, probe.calls.get())
    }

    @Test fun `flush wakes when the receipt completes even if the pool is slow to recycle`() {
        val releasing = CountDownLatch(1)
        val release = CountDownLatch(1)
        val pool = object : Intercept(source) {
            override fun release(connection: Connection) {
                releasing.countDown()
                try { release.pass() } finally { connection.close() }
            }
        }
        val gate = Gate(pool)
        Publisher(gate, PublisherConfig { linger = Duration.ZERO }).use { p ->
            val receipt = p.send(item())
            val flush = FutureTask { p.flush() }
            try {
                gate.entered.pass()
                val waiter = Thread.startVirtualThread(flush)
                eventually { waiter.state == Thread.State.TIMED_WAITING }
                gate.proceed.countDown()
                releasing.pass()
                assertEquals(0L, receipt.get(2, SECONDS).offset)
                flush.get(2, SECONDS)
                assertThrows(TimeoutException::class.java) { p.close(Duration.ZERO) }
            } finally {
                gate.proceed.countDown()
                release.countDown()
            }
        }
    }

    @Test fun `a receipt stage can refill a one record buffer using one connection`() {
        oneSlot(source).use { pool ->
            val config = PublisherConfig {
                linger = Duration.ZERO
                bufferMemory = 65
            }
            Publisher(pool, config).use { p ->
                val first = p.send(item())
                val done = first.toCompletableFuture().thenApply { p.send(item(1)).get(3, SECONDS).offset }
                assertEquals(0L, first.get(5, SECONDS).offset)
                assertEquals(1L, done.get(5, SECONDS))
            }
        }
    }

    @Test fun `linger fires without additional sends`() {
        Publisher(source).use { assertEquals(0L, it.send(item()).get(5, SECONDS).offset) }
    }

    @Test fun `independent receipt stages can await siblings flush and close`() {
        val probe = Intercept(source)
        Publisher(probe, waiting()).use { p ->
            lateinit var other: SendFuture
            val a = p.send(item())
            val done = a.toCompletableFuture().thenApply {
                check(!Thread.currentThread().name.startsWith("jpgmq-"))
                p.flush()
                other.get(5, SECONDS).offset
            }
            val stage = a.toCompletableFuture().thenApply {
                val sibling = other.toCompletableFuture().get(5, SECONDS)
                p.close()
                sibling.offset
            }
            other = p.send(item())
            assertFalse(a.cancel(true))
            assertTrue(other.toCompletableFuture().cancel(true))
            p.flush()
            assertEquals(1L, stage.get(6, SECONDS))
            assertEquals(1L, done.get(6, SECONDS))
            assertEquals(1, probe.calls.get())
            assertThrows(PublicationException::class.java) { p.send(item()) }
        }
    }

    @Test fun `capacity includes in flight messages and waiter resumes`() {
        val gate = Gate(source)
        Publisher(gate, PublisherConfig {
            bufferMemory = 65
            linger = Duration.ZERO
        }).use { p ->
            val first = p.send(item())
            gate.entered.pass()
            try {
                val result = CompletableFuture<SendFuture>()
                val waiting = Thread.startVirtualThread { result.complete(p.send(item())) }
                eventually { waiting.state == Thread.State.TIMED_WAITING }
                assertFalse(first.isDone)
                assertFalse(result.isDone)
                gate.proceed.countDown()
                assertEquals(1L, result.get(6, SECONDS).get(6, SECONDS).offset)
            } finally { gate.proceed.countDown() }
        }
    }

    @Test fun `capacity pressure lets queued topics keep gathering until taken`() {
        val other = create(TopicConfig("other", 1))
        val gates = List(2) { Gate(source) }
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement) =
                gates.getOrNull(calls.get() - 1)?.execute(connection, statement) ?: statement.executeQuery()
        }
        val second = PublishRecord(other, byteArrayOf(1))
        Publisher(probe, waiting {
            bufferMemory = 260
            batchSize = 130
        }).use { p ->
            try {
                // Hold 130 bytes in flight, then fill the rest with two lingering topics.
                val first = p.send(PublishRecord(topic, null, ByteArray(66), partition = 0))
                gates[0].entered.pass()
                val a = p.send(item())
                val b = p.send(second)
                val blocked = FutureTask { p.send(second) }
                val thread = Thread.startVirtualThread(blocked)
                eventually { thread.state == Thread.State.TIMED_WAITING }
                gates[0].proceed.countDown()
                gates[1].entered.pass()
                val later = blocked.get(5, SECONDS)
                gates[1].proceed.countDown()
                p.flush()
                assertEquals(listOf(0L, 1L, 0L, 1L), listOf(first, a, b, later).map { it.get().offset })
                assertEquals(3, probe.calls.get())
            } finally { gates.forEach { it.proceed.countDown() } }
        }
    }

    @Test fun `capacity timeouts and invalid sends leave queue healthy`() {
        val gate = Gate(source)
        Publisher(gate, PublisherConfig {
            bufferMemory = 65
            maxBlock = Duration.ZERO
        }).use { p ->
            val first = p.send(item())
            gate.entered.pass()
            try {
                assertThrows(PublicationException::class.java) { p.send(item()) }
                assertThrows(PublicationException::class.java) { p.send(PublishRecord(topic, ByteArray(MIB + 1))) }
                assertThrows(TimeoutException::class.java) { p.flush(Duration.ZERO) }
            } finally { gate.proceed.countDown() }
            assertEquals(0L, first.get(6, SECONDS).offset)
        }
    }

    @Test fun `prefix flush excludes later blocked send`() {
        val gates = List(2) { Gate(source) }
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement) =
                gates[calls.get() - 1].execute(connection, statement)
        }
        Publisher(probe, waiting()).use { p ->
            try {
                val a = p.send(item())
                val prefix = CompletableFuture<Unit>()
                Thread.startVirtualThread { prefix.complete(p.flush()) }
                gates[0].entered.pass()
                val b = p.send(item())
                val later = CompletableFuture<Unit>()
                Thread.startVirtualThread { later.complete(p.flush()) }
                gates[0].proceed.countDown()
                gates[1].entered.pass()
                prefix.get(5, SECONDS)
                assertTrue(a.isDone)
                assertFalse(b.isDone)
                assertFalse(later.isDone)
            } finally { gates.forEach { it.proceed.countDown() } }
        }
    }

    @Test fun `drain closes executing and queued batch`() {
        val gate = Gate(source)
        val p = Publisher(gate, waiting { batchSize = 65 })
        val a = p.send(item())
        gate.entered.pass()
        val b = p.send(item())
        val closed = CountDownLatch(1)
        try {
            val closer = Thread.startVirtualThread { p.close(); closed.countDown() }
            eventually { closer.state == Thread.State.TIMED_WAITING }
            assertThrows(PublicationException::class.java) { p.send(item()) }
        } finally { gate.proceed.countDown() }
        closed.pass()
        assertEquals(listOf(0L, 1L), listOf(a.get().offset, b.get().offset))
        assertEquals(2, gate.calls.get())
    }

    @Test fun `close must join even an idle sender after the last receipt`() {
        Publisher(source, PublisherConfig { automaticCleanup = false; linger = Duration.ZERO }).use { p ->
            p.send(item()).get(5, SECONDS)
            // Hold the queue lock across close so the woken sender cannot exit until we let go.
            fun field(name: String) = Publisher::class.java.getDeclaredField(name).apply { isAccessible = true }.get(p)
            val lock = field("lock") as ReentrantLock
            val changed = field("changed") as Condition
            eventually {
                lock.withLock {
                    if (!lock.hasWaiters(changed)) return@withLock false
                    assertThrows(TimeoutException::class.java) { p.close(Duration.ZERO) }
                    true
                }
            }
        }
    }

    @Test fun `deadline distinguishes executing and queued work then joins`() {
        val gate = Gate(source)
        val p = Publisher(gate, waiting { batchSize = 65 })
        val a = p.send(item())
        gate.entered.pass()
        val b = p.send(item())
        try {
            assertThrows(TimeoutException::class.java) { p.close(Duration.ZERO) }
            assertEquals(WriteOutcome.UNKNOWN, outcome(a))
            assertEquals(WriteOutcome.NOT_COMMITTED, outcome(b))
        } finally {
            gate.proceed.countDown()
            p.close()
        }
        assertEquals(1, gate.calls.get())
        assertFalse(gate.owner.isAlive)
    }

    @Test fun `recovery after rejected or uncertain batch continues with no retry`() {
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (calls.get() == 1) throw SQLException("rejected", "23514")
                val result = statement.executeQuery()
                if (calls.get() == 2) throw SQLException("lost", "08006")
                return result
            }
        }
        Publisher(probe, waiting { batchSize = 130 }).use { p ->
            val records = List(6) {
                // Delimit the three fault injections even if the sender is still executing.
                if (it == 2 || it == 4) runCatching { p.flush(Duration.ZERO) }.onFailure { e ->
                    assertInstanceOf(TimeoutException::class.java, e)
                }
                p.send(item(it))
            }
            p.flush()
            assertEquals(List(2) { WriteOutcome.NOT_COMMITTED }, records.take(2).map(::outcome))
            assertEquals(List(2) { WriteOutcome.UNKNOWN }, records.drop(2).take(2).map(::outcome))
            assertEquals(listOf(2L, 3L), records.takeLast(2).map { it.get().offset })
            assertEquals(3, probe.calls.get())
        }
    }

    @Test fun `ordering within each of four concurrent submitters`() {
        Publisher(source).use { p ->
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                val jobs = List(4) {
                    tasks.submit<List<SendFuture>> { List(200) { n -> p.send(item(n)) } }
                }
                val groups = jobs.map { it.get(6, SECONDS) }
                p.flush()
                val offsets = groups.map { group -> group.map { it.get().offset } }
                offsets.forEach { assertEquals(it.sorted(), it) }
                assertEquals((0L..799L).toList(), offsets.flatten().sorted())
            }
        }
    }

    private fun outcome(receipt: SendFuture): WriteOutcome =
        (assertThrows(ExecutionException::class.java) { receipt.get(5, SECONDS) }.cause as PublicationException).outcome

    @Test fun `single worker backlog gathers by topic and keeps partition order`() {
        val other = create(TopicConfig("other", 2))
        val gate = Gate(source)
        Publisher(gate, PublisherConfig { maxInFlightRequests = 1 }).use { p ->
            val first = p.send(PublishRecord(topic, null, ByteArray(16384), partition = 3))
            gate.entered.pass()
            val pending = try {
                List(400) { i ->
                    val t = if (i % 2 == 0) topic else other
                    p.send(PublishRecord(t, null, ByteArray(256), partition = i / 2 % 2))
                }
            } finally { gate.proceed.countDown() }
            p.flush()
            assertTrue(first.isDone)
            pending.forEachIndexed { i, f ->
                assertEquals(PublishedRecord(if (i % 2 == 0) topic else other, i / 2 % 2, i / 4L), f.get())
            }
            assertEquals(3, gate.calls.get())
        }
    }

    @Test fun `default single topic backlog outgrows the byte target`() {
        val gate = Gate(source)
        Publisher(gate).use { p ->
            p.send(PublishRecord(topic, null, ByteArray(16384), partition = 0))
            gate.entered.pass()
            val pending = try {
                List(300) { p.send(PublishRecord(topic, null, ByteArray(256), partition = 0)) }
            } finally { gate.proceed.countDown() }
            p.flush()
            assertEquals(300L, pending.last().get().offset)
            assertEquals(2, gate.calls.get())
        }
    }

    @Test fun `ready topic passes lingering topic and flush waits for both but excludes later admissions`() {
        val other = create(TopicConfig("other", 1))
        val gates = List(3) { Gate(source) }
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement) =
                gates[calls.get() - 1].execute(connection, statement)
        }
        Publisher(probe, waiting { batchSize = 130 }).use { p ->
            try {
                val cold = p.send(item())
                val hot = p.send(PublishRecord(other, ByteArray(100)))
                gates[0].entered.pass()
                val flush = FutureTask { p.flush() }
                val waiter = Thread.startVirtualThread(flush)
                eventually { waiter.state == Thread.State.TIMED_WAITING }
                val later = p.send(PublishRecord(topic, null, ByteArray(100), partition = 0))
                gates[0].proceed.countDown()
                gates[1].entered.pass()
                assertTrue(hot.isDone)
                assertFalse(cold.isDone)
                assertFalse(flush.isDone)
                gates[1].proceed.countDown()
                gates[2].entered.pass()
                flush.get(5, SECONDS)
                assertEquals(0L, cold.get().offset)
                assertFalse(later.isDone)
            } finally { gates.forEach { it.proceed.countDown() } }
        }
    }

    @Test fun `a rejection affects only the gathered topic`() {
        val other = create(TopicConfig("other", 1))
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (calls.get() == 1) throw SQLException("rejected", "23514")
                return statement.executeQuery()
            }
        }
        Publisher(probe, waiting()).use { p ->
            val a = p.send(item())
            val b = p.send(PublishRecord(other, null))
            val c = p.send(item())
            p.flush()
            assertEquals(WriteOutcome.NOT_COMMITTED, outcome(a))
            assertEquals(WriteOutcome.NOT_COMMITTED, outcome(c))
            assertEquals(0L, b.get().offset)
            assertEquals(2, probe.calls.get())
        }
    }

    @Test fun `a spare worker takes a full batch without splitting another topic early`() {
        val growing = create(TopicConfig("growing", 1))
        val full = create(TopicConfig("full", 1))
        val gate = Gate(source)
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement) =
                if (calls.get() == 1) gate.execute(connection, statement) else statement.executeQuery()
        }
        Publisher(probe, PublisherConfig {
            linger = Duration.ofSeconds(20)
            batchSize = 64
            maxInFlightRequests = 2
        }).use { p ->
            try {
                p.send(item())
                gate.entered.pass()
                val first = p.send(PublishRecord(growing, null))
                val second = List(MAX_RECORDS) { p.send(PublishRecord(full, null)) }.last()
                assertEquals(MAX_RECORDS - 1L, second.get(5, SECONDS).offset)
                assertFalse(first.isDone)
                p.send(PublishRecord(growing, null))
            } finally { gate.proceed.countDown() }
            p.flush()
            assertEquals(3, probe.calls.get())
        }
    }

    @Test fun `parallel topics preserve order and flush waits for a blocked prefix`() {
        val other = create(TopicConfig("other", 1))
        val first = Gate(source)
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement) =
                if (calls.get() == 1) first.execute(connection, statement) else statement.executeQuery()
        }
        Publisher(probe, PublisherConfig {
            maxInFlightRequests = 2
            linger = Duration.ZERO
        }).use { p ->
            try {
                val a = p.send(item())
                first.entered.pass()
                val b = p.send(item())
                val c = p.send(PublishRecord(other, null))
                assertEquals(0L, c.get(4, SECONDS).offset)
                assertFalse(b.isDone)
                assertThrows(TimeoutException::class.java) { p.flush(Duration.ZERO) }
                first.proceed.countDown()
                p.flush()
                assertEquals(0L, a.get().offset)
                assertEquals(1L, b.get().offset)
            } finally { first.proceed.countDown() }
        }
    }

    @Test fun `a full backlog yields to another ready topic and flush fences the remainder`() {
        val other = create(TopicConfig("other", 1))
        val gates = List(5) { Gate(source) }
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement) =
                gates[calls.get() - 1].execute(connection, statement)
        }
        Publisher(probe, PublisherConfig { maxInFlightRequests = 1 }).use { p ->
            try {
                p.send(PublishRecord(topic, null, ByteArray(16384), partition = 0))
                gates[0].entered.pass()
                val first = List(MAX_RECORDS) { p.send(item()) }
                val next = p.send(PublishRecord(other, ByteArray(16384)))
                val rest = List(300) { p.send(item()) }
                val flush = FutureTask { p.flush() }
                val waiter = Thread.startVirtualThread(flush)
                eventually { waiter.state == Thread.State.TIMED_WAITING }
                val later = p.send(PublishRecord(topic, null, ByteArray(16384), partition = 0))
                gates[0].proceed.countDown()
                gates[1].entered.pass()
                gates[1].proceed.countDown()
                gates[2].entered.pass()
                assertTrue(first.all { it.isDone })
                assertFalse(next.isDone)
                gates[2].proceed.countDown()
                gates[3].entered.pass()
                assertTrue(next.isDone)
                assertFalse(rest.first().isDone)
                assertFalse(flush.isDone)
                gates[3].proceed.countDown()
                gates[4].entered.pass()
                flush.get(5, SECONDS)
                assertEquals(MAX_RECORDS + 300L, rest.last().get().offset)
                assertFalse(later.isDone)
                gates[4].proceed.countDown()
                assertEquals(MAX_RECORDS + 301L, later.get(5, SECONDS).offset)
            } finally { gates.forEach { it.proceed.countDown() } }
        }
        assertEquals(5, probe.calls.get())
    }
}
