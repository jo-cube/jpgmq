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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException

// The caller leaves only after admission. The uncancellable result lets the
// test put another call behind the same gate without a timing assumption.
internal fun pendingPublish(action: () -> Unit): Future<List<PublishedRecord>> {
    val result = FutureTask { assertThrows(PublishInterruptedException::class.java, action) }
    val caller = Thread.startVirtualThread(result)
    eventually { result.isDone || caller.state == Thread.State.WAITING }
    caller.interrupt()
    val pending = checkNotNull(result.get(5, SECONDS).pending)
    assertFalse(pending.cancel(true))
    return pending
}

internal class SharedPublishTest : StorageFixture() {
    private fun item(partition: Int = 0, size: Int = 1) = PublishRecord(topic, null, ByteArray(size), partition = partition)

    private fun Future<*>.failure(outcome: WriteOutcome): PublicationException {
        val error = assertThrows(ExecutionException::class.java) { get(5, SECONDS) }
        val cause = assertInstanceOf(PublicationException::class.java, error.cause)
        assertEquals(outcome, cause.outcome)
        return cause
    }

    @Test fun `overlapping lists and calls larger than half a statement pass a busy writer intact`() {
        val gate = Gate(source)
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet =
                if (calls.get() == 1) gate.execute(connection, statement) else statement.executeQuery()
        }
        Publisher(probe).use { p ->
            try {
                val first = pendingPublish { p.publish(item()) }
                gate.entered.pass()
                fun at(part: Int, offset: Long) = PublishedRecord(topic, part, offset)
                val both = p.publish(listOf(item(1), item(), item(1)))
                assertEquals(listOf(at(1, 0), at(0, 0), at(1, 1)), both)
                val count = MAX_RECORDS / 2 + 1
                val large = p.publish(List(count) { item() })
                assertEquals((1L..count.toLong()).toList(), large.map { it.offset })
                gate.proceed.countDown()
                assertEquals(at(0, count + 1L), first.get(5, SECONDS).single())
            } finally { gate.proceed.countDown() }
        }
        assertEquals(3, probe.calls.get())
    }

    @Test fun `a checkout can gather whole calls routed to the same partition`() {
        val entered = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val probe = object : Intercept(source) {
            override fun getConnection(): Connection {
                entered.countDown()
                proceed.pass()
                return super.getConnection()
            }
        }
        Publisher(probe, PublisherConfig { automaticCleanup = false }).use { p ->
            try {
                val a = pendingPublish { p.publish(item()) }
                entered.pass()
                val b = pendingPublish { p.publish(listOf(PublishRecord(topic, null), item())) }
                proceed.countDown()
                assertEquals(0L, a.get(5, SECONDS).single().offset)
                assertEquals(listOf(1L, 2L), b.get(5, SECONDS).map { it.offset })
            } finally { proceed.countDown() }
        }
        assertEquals(1, probe.calls.get())
    }

    @ParameterizedTest @ValueSource(ints = [1, 5])
    fun `one or five statements start and the next expires before checkout`(places: Int) {
        val released = CountDownLatch(places)
        val proceed = CountDownLatch(1)
        val probe = object : Intercept(source) {
            override fun release(connection: Connection) {
                connection.close()
                released.countDown()
                proceed.pass()
            }
        }
        Publisher(probe, PublisherConfig {
            automaticCleanup = false
            if (places == 1) maxInFlightPerPartition = 1
            requestTimeout = Duration.ofMillis(500)
        }).use { p ->
            try {
                // Hold each worker in release, outside the statement cancellation timer.
                repeat(places) { assertEquals(it.toLong(), p.publish(item()).offset) }
                released.pass()
                val a = pendingPublish { p.publish(item()) }
                val b = pendingPublish { p.publish(item()) }
                val x = a.failure(WriteOutcome.NOT_COMMITTED)
                val y = b.failure(WriteOutcome.NOT_COMMITTED)
                assertNotSame(x, y)
                assertSame(x.cause, y.cause)
                assertInstanceOf(TimeoutException::class.java, x.cause)
            } finally { proceed.countDown() }
        }
        assertEquals(places, probe.calls.get())
        assertEquals(places.toString(), scalar("SELECT count(*) FROM jpgmq.messages_events"))
    }

    @Test fun `request timeout cancels one shared statement and leaves the next offset free`() {
        val recycled = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val probe = object : Intercept(source) {
            override fun release(connection: Connection) {
                connection.close()
                if (calls.get() == 1) {
                    recycled.countDown()
                    proceed.pass()
                }
            }
        }
        Publisher(probe, PublisherConfig {
            automaticCleanup = false
            maxInFlightPerPartition = 1
            requestTimeout = Duration.ofMillis(500)
        }).use { p ->
            assertEquals(0L, p.publish(item()).offset)
            recycled.pass()
            source.connection.use { c ->
                c.autoCommit = false
                try {
                    p.publish(c, listOf(item()))
                    val receipts = List(2) { pendingPublish { p.publish(item()) } }
                    proceed.countDown()
                    waitForBlocker(c)
                    receipts.forEach { assertEquals("57014", it.failure(WriteOutcome.NOT_COMMITTED).sqlState) }
                } finally { proceed.countDown(); c.rollback() }
            }
            assertEquals(1L, p.publish(item()).offset)
        }
        assertEquals(3, probe.calls.get())
    }

    @Test fun `invalid messages cannot join a waiting write`() {
        val gate = Gate(source)
        Publisher(gate, PublisherConfig { maxInFlightPerPartition = 1 }).use { p ->
            try {
                val first = pendingPublish { p.publish(item()) }
                gate.entered.pass()
                val a = pendingPublish { p.publish(item()) }
                for (bad in listOf(item(-1), item(4), item(size = MIB + 1),
                    PublishRecord(topic, null, null, headers = listOf(Header("\uD800", byteArrayOf()))),
                    PublishRecord(topic, null, ByteArray(MIB - 1), headers = listOf(Header("é", byteArrayOf()))))) {
                    val error = assertThrows(PublicationException::class.java) { p.publish(listOf(item(), bad)) }
                    assertEquals(WriteOutcome.NOT_COMMITTED, error.outcome)
                }
                val binary = Header("é\u0000", byteArrayOf(-1, 0))
                val b = pendingPublish { p.publish(PublishRecord(topic, null, null, headers = listOf(binary), partition = 0)) }
                gate.proceed.countDown()
                assertEquals(listOf(0L, 1L, 2L), listOf(first, a, b).map { it.get(5, SECONDS).single().offset })
            } finally { gate.proceed.countDown() }
        }
        assertEquals(2, gate.calls.get())
    }

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `a whole call that crosses the shared limit starts another statement`(bytes: Boolean) {
        val gate = Gate(source)
        val half = if (bytes) List(8) { item(size = MIB) } else List(MAX_RECORDS / 2) { item(size = 0) }
        Publisher(gate, PublisherConfig { maxInFlightPerPartition = 1 }).use { p ->
            try {
                val first = pendingPublish { p.publish(item()) }
                gate.entered.pass()
                val a = pendingPublish { p.publish(half) }
                val b = pendingPublish { p.publish(half) }
                // The full batch must get the next place, ahead of newer batches.
                val newer = List(if (bytes) 1 else 6) { pendingPublish { p.publish(half) } }
                gate.proceed.countDown()
                val all = (listOf(first, a, b) + newer).map { it.get(10, SECONDS) }
                assertEquals(listOf(1) + List(2 + newer.size) { half.size }, all.map { it.size })
                assertEquals((0L..half.size.toLong() * (2 + newer.size)).toList(), all.flatten().map { it.offset })
            } finally { gate.proceed.countDown() }
        }
        assertEquals(if (bytes) 3 else 5, gate.calls.get())
    }

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `a shared lost reply or server rejection reaches every caller once`(lost: Boolean) {
        val gate = Gate(source)
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (calls.get() == 1) return gate.execute(connection, statement)
                if (lost) {
                    statement.executeQuery().close()
                    throw SQLException("reply lost", "08006")
                }
                return statement.executeQuery()
            }
        }
        if (!lost) db.execute("UPDATE jpgmq.heads SET next_offset=${Long.MAX_VALUE - 2} WHERE partition_id=0")
        Publisher(probe, PublisherConfig { maxInFlightPerPartition = 1 }).use { p ->
            try {
                val first = pendingPublish { p.publish(item()) }
                gate.entered.pass()
                val a = pendingPublish { p.publish(item()) }
                val b = pendingPublish { p.publish(listOf(item(), item())) }
                gate.proceed.countDown()
                first.get(5, SECONDS)
                for (receipt in listOf(a, b)) {
                    val failure = receipt.failure(if (lost) WriteOutcome.UNKNOWN else WriteOutcome.NOT_COMMITTED)
                    assertEquals(if (lost) "08006" else "22003", failure.sqlState)
                }
            } finally { gate.proceed.countDown() }
        }
        assertEquals(2, probe.calls.get())
        assertEquals(if (lost) "4" else "1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
    }

    @Test fun `close drains keyless singles in one waiting batch per partition`() {
        val gate = Gate(source)
        val p = Publisher(gate, PublisherConfig { maxInFlightPerPartition = 1 })
        val receipts = try {
            repeat(4) { partition -> pendingPublish { p.publish(item(partition)) } }
            eventually { gate.calls.get() == 4 }
            List(8) { pendingPublish { p.publish(PublishRecord(topic, null)) } }
        } finally {
            gate.proceed.countDown()
            p.close()
        }
        assertEquals(8, gate.calls.get())
        receipts.forEachIndexed { index, receipt ->
            assertTrue(receipt.isDone)
            assertEquals(PublishedRecord(topic, index % 4, 1L + index / 4), receipt.get().single())
        }
    }

    @Test fun `close timeout distinguishes a running statement from its waiting successors`() {
        val gate = Gate(source)
        Publisher(gate, PublisherConfig { maxInFlightPerPartition = 1 }).use { p ->
            try {
                val running = pendingPublish { p.publish(item()) }
                gate.entered.pass()
                val waiting = List(2) { pendingPublish { p.publish(item()) } }
                assertThrows(TimeoutException::class.java) { p.close(Duration.ZERO) }
                running.failure(WriteOutcome.UNKNOWN)
                waiting.forEach { it.failure(WriteOutcome.NOT_COMMITTED) }
            } finally { gate.proceed.countDown() }
        }
        assertEquals(1, gate.calls.get())
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
    }

    @Test fun `a database encoding error stays with its own caller`() {
        TestDatabase(win1252 = true).use { db ->
            val source = db.dataSource()
            Jpgmq.initialize(source)
            val created = source.connection.use { Jpgmq.createTopic(it, TopicConfig("legacy", 1)) }
            val opened = source.connection.use { Jpgmq.openTopic(it, "legacy") }
            val gate = Gate(source)
            val plain = PublishRecord(created, null)
            Publisher(gate, PublisherConfig { maxInFlightPerPartition = 1 }).use { p ->
                try {
                    val first = pendingPublish { p.publish(plain) }
                    gate.entered.pass()
                    val a = pendingPublish { p.publish(plain) }
                    val bad = pendingPublish { p.publish(PublishRecord(opened, null, null, headers = listOf(Header("🙂", byteArrayOf())))) }
                    val b = pendingPublish { p.publish(plain) }
                    gate.proceed.countDown()
                    assertEquals("22P05", bad.failure(WriteOutcome.NOT_COMMITTED).sqlState)
                    assertEquals(listOf(0L, 1L, 2L), listOf(first, a, b).map { it.get(5, SECONDS).single().offset }.sorted())
                } finally { gate.proceed.countDown() }
            }
            assertEquals(4, gate.calls.get())
        }
    }
}
