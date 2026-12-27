package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

internal fun StorageFixture.consumer(
    pool: DataSource = source,
    group: String = "workers",
    limit: Int = 500,
    start: AutoOffsetReset = AutoOffsetReset.EARLIEST,
    telemetry: OpenTelemetry? = null,
): Consumer = Consumer(pool, ConsumerConfig(group) {
    openTelemetry = telemetry
    automaticCleanup = false // Fixtures advance retention and compaction explicitly.
    autoOffsetReset = start
    maxPollRecords = limit
}).also { it.subscribe(subscription) }

internal fun StorageFixture.keyFor(p: Int): ByteArray? = if (!topic.compacted) null else
    generateSequence(0) { it + 1 }.map { it.toString().toByteArray() }
        .first { (murmur2(it) and Int.MAX_VALUE) % topic.config.partitions == p }

internal fun StorageFixture.publish(count: Int = 1, p: Int = 0, bytes: Int = 4) {
    Publisher(source, PublisherConfig { automaticCleanup = false }).use { producer ->
        producer.publish(List(count) { PublishRecord(topic, keyFor(p),
            ByteArray(bytes) { it.toByte() }, headers = listOf(Header("x", byteArrayOf(-1))), partition = p.takeUnless { topic.compacted }) })
    }
}

internal class CompactConsumerTest : ConsumerTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class ConsumerTest : StorageFixture() {
    private fun saved(p: Int = 0) = scalar("SELECT position FROM jpgmq.consumer_lag WHERE topic='${topic.config.name}' AND partition=$p").toLong()

    @Test fun `commit after durable seek is local unless a delivery was discarded`() {
        publish(4)
        val pool = Intercept(source)
        consumer(pool).use { c ->
            val first = c.poll(ZERO)
            c.commit()
            c.seek(TopicPartition(topic, 0), 1)
            pool.calls.set(0)
            c.commit()
            assertEquals(0, pool.calls.get())
            assertEquals(1L, saved())
            assertThrows(CommitException::class.java) { c.commit(first) }
            c.commit()
            c.poll(ZERO)
            c.seek(TopicPartition(topic, 0), 0)
            assertThrows(CommitException::class.java) { c.commit() }
        }
    }

    @Test fun `reopening after a history change discards buffered records and fences old batches`() {
        publish()
        val old = consumer(limit = 1).use { c ->
            c.commit(c.poll(ZERO))
            publish(2)
            val batch = c.poll(ZERO)
            assertEquals(1L, batch.single().offset)
            c.pause(listOf(TopicPartition(topic, 0)))
            batch
        }
        // Model a promoted replica with just the acknowledged prefix, then reuse both offsets.
        db.execute("""
            DELETE FROM jpgmq.log_${topic.id} WHERE partition_id=0 AND base_offset=1;
            UPDATE jpgmq.heads SET next_offset=1 WHERE topic_id=${topic.id} AND partition_id=0
        """)
        publish(3, bytes = 8)
        consumer().use { c ->
            assertThrows(CommitException::class.java) { c.commit(old) }
            assertEquals(1L, saved())
            val fresh = c.poll(ZERO)
            assertEquals(listOf(1L, 2L, 3L), fresh.map { it.offset })
            assertTrue(fresh.all { it.value!!.size == 8 })
            c.commit(fresh)
            assertEquals(4L, saved())
        }
    }

    @Test fun `buffered polls and duplicate commits are local and saving the prefix costs one statement`() {
        val pool = Intercept(source)
        publish(7)
        consumer(pool, limit = 2).use { c ->
            val a = c.poll(ZERO)
            assertEquals(listOf(0L, 1L), a.map { it.offset })
            assertArrayEquals(byteArrayOf(-1), a.first().headers.single().value)
            assertArrayEquals(keyFor(0), a.first().key)
            assertArrayEquals(byteArrayOf(0, 1, 2, 3), a.first().value)
            pool.calls.set(0)
            val b = c.poll(ZERO)
            assertEquals(listOf(2L, 3L), b.map { it.offset })
            assertEquals(0, pool.calls.get())
            c.commit(b)
            c.commit(a)
            c.commit()
            c.commit(b)
            assertEquals(1, pool.calls.get())
            assertEquals(4L, saved())
            val d = c.poll(ZERO)
            c.poll(ZERO)
            c.commit(d)
            assertEquals(6L, saved())
            c.commit()
            assertEquals(7L, saved())
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `fetch budget counts across rows and always admits a large first row`() {
        repeat(4) { publish(bytes = 1000) }
        val pool = Intercept(source)
        Consumer(pool, ConsumerConfig("tiny") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 1
            fetchMaxBytes = 1500
        }).use { c ->
            c.subscribe(subscription)
            c.poll(ZERO)
            pool.calls.set(0)
            assertEquals(1L, c.poll(ZERO).single().offset)
            assertEquals(0, pool.calls.get())
            assertEquals(2L, c.poll(ZERO).single().offset)
            assertEquals(1, pool.calls.get())
        }
    }

    @Test fun `heartbeat forces a check even with a buffered suffix and nothing unsaved`() {
        publish(4, p = 3)
        val state = Consumption(source, ConsumerConfig("workers") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 1
        }, subscription)
        try {
            state.fetch()
            state.deliver()
            state.commit(null)
            consumer().use { other ->
                assertTrue(other.poll(ZERO).isEmpty())
                assertTrue(state.canDrain())
                state.heartbeat()
                assertFalse(state.canDrain())
                state.fetch()
                state.commit(null)
                assertTrue(state.deliver().isEmpty())
                assertEquals(1L, other.poll(ZERO).first().offset)
            }
        } finally { state.leave() }
    }

    @Test fun `a low fetch wait caps repeated empty reads`() {
        var finished: Long? = null
        var longest = 0L
        val pool = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if ("WITH me AS" !in statement.toString()) return statement.executeQuery()
                finished?.let { longest = maxOf(longest, System.nanoTime() - it) }
                return statement.executeQuery().also { finished = System.nanoTime() }
            }
        }
        Consumer(pool, ConsumerConfig("quiet") {
            automaticCleanup = false
            fetchMaxWait = Duration.ofMillis(5)
        }).use { c ->
            c.subscribe(subscription)
            c.poll(ZERO)
            finished = null
            assertTrue(c.poll(Duration.ofSeconds(1)).isEmpty())
        }
        assertTrue(longest in 1..Duration.ofMillis(150).toNanos(), "Longest pause between reads: ${Duration.ofNanos(longest)}")
    }

    @Test fun `giant first row clips at restart and its buffered suffix survives truncate`() {
        publish(4, bytes = 220000)
        consumer(limit = 2).use { c ->
            assertEquals(listOf(0L, 1L), c.poll(ZERO).map { it.offset })
            c.commit()
        }
        consumer(limit = 1).use { c ->
            val a = c.poll(ZERO)
            assertEquals(2L, a.single().offset)
            db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
            c.commit(a)
            assertEquals(3L, saved())
            assertEquals(3L, c.poll(ZERO).single().offset)
        }
        consumer().use { c ->
            if (topic.compacted) {
                assertThrows(java.sql.SQLException::class.java) { c.poll(ZERO) }
                return
            }
            val e = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(3L, e.from)
            assertEquals(4L, e.until)
        }
    }

    @Test fun `a hot partition cannot starve its neighbours or lose their outstanding work`() {
        repeat(3) { publish() }
        publish(p = 1)
        consumer(limit = 1).use { c ->
            assertEquals(0, c.poll(ZERO).single().topicPartition.partition)
            assertEquals(1, c.poll(ZERO).single().topicPartition.partition)
            c.commit()
            assertEquals(1L, saved(0))
            assertEquals(1L, saved(1))
        }
    }

    @Test fun `losing one partition rejects the whole acknowledgement and rewinds retained partitions`() {
        repeat(4) { publish(p = it) }
        consumer().use { a ->
            val all = a.poll(ZERO)
            assertEquals(4, all.size)
            consumer().use { b ->
                assertTrue(b.poll(ZERO).isEmpty())
                db.execute("UPDATE jpgmq.assignments SET member_id=next_member_id,next_member_id=NULL," +
                    "generation=generation+1 WHERE next_member_id IS NOT NULL")
                assertEquals(2, b.poll(ZERO).size)
                assertEquals(WriteOutcome.NOT_COMMITTED, assertThrows(CommitException::class.java) { a.commit(all) }.outcome)
                repeat(2) {
                    assertEquals(WriteOutcome.NOT_COMMITTED, assertThrows(CommitException::class.java) { a.commit() }.outcome)
                }
                assertEquals("0", scalar("SELECT sum(position) FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
                assertEquals(2, a.poll(ZERO).size)
                assertThrows(CommitException::class.java) { a.commit(all) }
                assertEquals(2, a.poll(ZERO).size)
            }
            assertEquals(2, a.poll(ZERO).size)
            a.commit()
            assertEquals("4", scalar("SELECT sum(position) FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
        }
    }

    @Test fun `an ended lease can acknowledge before replacement and the next poll rejoins`() {
        publish(2)
        consumer(limit = 1).use { c ->
            val batch = c.poll(ZERO)
            val old = scalar("SELECT member_id FROM jpgmq.members")
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            c.commit(batch)
            // A buffered suffix may still be handed out before the next read.
            assertEquals(1L, c.poll(ZERO).single().offset)
            c.commit()
            assertTrue(c.poll(ZERO).isEmpty())
            assertNotEquals(old, scalar("SELECT member_id FROM jpgmq.members"))
        }
    }

    @Test fun `interrupt after fetch retains the undelivered record on either caller thread`() {
        publish(2)
        for (virtual in listOf(false, true)) {
            val pool = FetchGate(source)
            consumer(pool, "g-$virtual", 1).use { c ->
                val read = FutureTask { runCatching { c.poll(ZERO) } }
                val thread = if (virtual) Thread.startVirtualThread(read) else Thread.ofPlatform().start(read)
                try {
                    pool.entered.pass()
                    assertThrows(IllegalStateException::class.java) { c.commit() }
                    thread.interrupt()
                    assertInstanceOf(InterruptedException::class.java, read.get(5, SECONDS).exceptionOrNull())
                } finally { pool.proceed.countDown() }
                assertEquals(0L, c.poll(ZERO).single().offset)
                assertEquals(1L, c.poll(ZERO).single().offset)
            }
        }
    }

    @Test fun `deadline returns while the worker still owns a fetched page`() {
        publish()
        val pool = FetchGate(source)
        consumer(pool).use { c ->
            try {
                val empty = c.poll(Duration.ofMillis(100))
                assertTrue(empty.isEmpty())
                pool.entered.pass()
            } finally { pool.proceed.countDown() }
            assertEquals(0L, c.poll(ZERO).single().offset)
        }
    }

    @Test fun `a poll beyond the nanosecond range delivers and honors wakeup`() {
        publish()
        consumer().use { c ->
            val wait = Duration.ofMillis(Long.MAX_VALUE)
            assertEquals(0L, c.poll(wait).single().offset)
            c.wakeup()
            assertThrows(WakeupException::class.java) { c.poll(wait) }
        }
    }

    @Test fun `wakeup and close release the waiting caller without lending its socket to anyone else`() {
        val pool = FetchGate(source)
        val c = consumer(pool)
        val read = FutureTask { runCatching { c.poll(Duration.ofSeconds(10)) } }
        Thread.startVirtualThread(read)
        try {
            pool.entered.pass()
            c.wakeup()
            assertInstanceOf(WakeupException::class.java, read.get(5, SECONDS).exceptionOrNull())
            assertThrows(TimeoutException::class.java) { c.close(ZERO) }
        } finally {
            pool.proceed.countDown()
            c.close()
        }
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
        source.assertReleased()
    }
}

internal class FetchGate(source: DataSource) : Intercept(source) {
    val entered = CountDownLatch(1)
    val proceed = CountDownLatch(1)
    @Volatile var armed = true
    override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
        val rows = statement.executeQuery()
        if (armed && "WITH me AS" in statement.toString()) {
            entered.countDown()
            proceed.pass()
        }
        return rows
    }
}

internal open class TimeBasedGapTest : StorageFixture() {
    private fun saved() = scalar("SELECT position FROM jpgmq.consumer_lag WHERE topic='${topic.config.name}' AND partition=0").toLong()

    @Test fun `rolling back after expiry reports the missing prefix from the saved position`() {
        publish(3)
        consumer(limit = 1).use { c ->
            val first = c.poll(ZERO)
            c.poll(ZERO)
            c.poll(ZERO)
            publish()
            db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
            assertEquals(3L, assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }.from)
            assertThrows(IllegalStateException::class.java) { c.commit(first) { error("abandon") } }
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(0L, gap.from)
            assertEquals(4L, gap.until)
            assertEquals(0L, saved())
        }
    }

    @Test fun `the guide skips only an approved expired range on a DELETE topic`() {
        fun pollOrders(reader: Consumer, approve: (ExpiredMessagesException) -> Boolean): ConsumerBatch {
            while (true) {
                try {
                    return reader.poll(Duration.ofSeconds(1))
                } catch (error: ExpiredMessagesException) {
                    if (!approve(error)) throw error
                    reader.seek(error.topicPartition, error.until)
                }
            }
        }

        consumer().use { reader ->
            assertTrue(reader.poll(ZERO).isEmpty())
            publish(2)
            db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
            publish()
            assertThrows(ExpiredMessagesException::class.java) { pollOrders(reader) { false } }
            assertEquals(0L, saved())
            val batch = pollOrders(reader) { it.from == 0L && it.until == 2L }
            assertEquals(2L, saved())
            assertEquals(2L, batch.single().offset)
            reader.commit(batch)
            assertEquals(3L, saved())
        }
    }

    @Test fun `an abandoned gap cannot override a subsequent seek`() {
        publish()
        consumer().use { it.poll(ZERO) }
        db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
        val pool = FetchGate(source)
        consumer(pool).use { c ->
            val wait = FutureTask { runCatching { c.poll(ZERO) } }
            Thread.startVirtualThread(wait)
            try {
                pool.entered.pass()
                c.wakeup()
                assertInstanceOf(WakeupException::class.java, wait.get(5, SECONDS).exceptionOrNull())
            } finally { pool.proceed.countDown() }
            c.seekToEnd(TopicPartition(topic, 0))
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `a hole in the middle ends delivery and requires a durable decision`() {
        repeat(3) { publish() }
        db.execute("DELETE FROM jpgmq.log_${topic.id} WHERE base_offset=1")
        consumer().use { c ->
            val prefix = c.poll(ZERO)
            assertEquals(listOf(0L), prefix.map { it.offset })
            c.commit(prefix)
            repeat(2) {
                val e = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
                assertEquals("workers", e.groupId)
                assertEquals(TopicPartition(topic, 0), e.topicPartition)
                assertEquals(1L, e.from)
                assertEquals(2L, e.until)
            }
            c.seek(TopicPartition(topic, 0), 2)
            assertThrows(CommitException::class.java) { c.commit(prefix) }
        }
        consumer().use { c ->
            assertEquals(2L, c.poll(ZERO).single().offset)
            c.seekToEnd(TopicPartition(topic, 0))
            assertTrue(c.poll(ZERO).isEmpty())
            c.seekToBeginning(TopicPartition(topic, 0))
            assertEquals(0L, c.poll(ZERO).single().offset)
            c.seek(TopicPartition(topic, 0), 7)
            val failure = assertThrows(DataLossException::class.java) { c.poll(ZERO) }
            assertEquals(3L, failure.head)
            c.seekToEnd(TopicPartition(topic, 0))
        }
    }
}
