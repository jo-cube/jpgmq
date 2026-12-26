package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration.ZERO

internal open class CompactReadTest : CompactFixture() {
    private fun reader(bytes: Int, limit: Int = 500) = Consumer(source, ConsumerConfig("workers") {
        automaticCleanup = false
        autoOffsetReset = AutoOffsetReset.EARLIEST
        fetchMaxBytes = bytes
        maxPollRecords = limit
    }).also { it.subscribe(subscription) }

    @Test fun `sparse starts and an empty suffix are acknowledged with effects`() {
        state { deleteRetention = ZERO }
        put(item("a"), item("a", "v"), item("b", null))
        rotate()
        steps(3)
        reader(MIB).use { c ->
            val batch = c.poll(ZERO)
            assertEquals(1L, batch.single().offset)
            assertEquals(0L, batch.starts[TopicPartition(topic, 0)])
            assertEquals(3L, batch.ends[TopicPartition(topic, 0)]?.end)
            c.commit(batch) { it.createStatement().use { s -> s.execute("SELECT 1") } }
            assertEquals("3", scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
        }
    }

    @Test fun `first large retained value and exact budget at the log boundary`() {
        state()
        put(item("a", "v".repeat(9000)), item("b", "x".repeat(99)))
        rotate()
        steps(2)
        put(item("c"), item("d"), item("e"))
        reader(100).use { c ->
            assertEquals(0L, c.poll(ZERO).single().offset)
            assertEquals(1L, c.poll(ZERO).single().offset)
            assertEquals(listOf(2L, 3L, 4L), c.poll(ZERO).map { it.offset })
        }
        reader(1, 1).use { c ->
            c.poll(ZERO)
            c.seek(TopicPartition(topic, 0), 3)
            assertEquals(3L, c.poll(ZERO).single().offset)
            assertEquals(4L, c.poll(ZERO).single().offset)
        }
    }

    @Test fun `a log hole after the first row stops a read after one locked retry`() {
        state()
        repeat(3) { put(item("$it")) }
        db.execute("DELETE FROM $log WHERE base_offset=1")
        val pool = Intercept(source)
        consumer(pool).use { c ->
            val error = assertThrows(SQLException::class.java) { c.poll(ZERO) }
            assertTrue("partition 0 missing log offset 1" in error.message!!, error.message)
            assertEquals("0", scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
        }
    }

    @Test fun `an old snapshot that meets truncate is retried under read locks`() {
        state()
        put(item("key"))
        val config = ConsumerConfig("old") { autoOffsetReset = AutoOffsetReset.EARLIEST }
        val member = Membership(source, config, subscription).join()
        rotate()
        var attempts = 0
        val page = source.readWithRetry(ReadGroup(subscription, true)) { connection ->
            val c = if (++attempts == 1) {
                // Establish the pre-fold snapshot before the leaf is opened.
                connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
                connection.autoCommit = false
                connection.createStatement().use { it.execute("SELECT * FROM jpgmq.heads") }
                steps(2)
                object : Connection by connection {
                    override fun prepareStatement(sql: String): PreparedStatement =
                        connection.prepareStatement(sql.replace("pg_catalog.current_setting('transaction_isolation')='read committed'", "true"))
                }
            } else {
                connection.createStatement().use { s ->
                    s.executeQuery("SELECT count(*) FROM pg_locks WHERE pid=pg_backend_pid() AND mode='AccessShareLock' " +
                        "AND relation='${log}_0'::regclass").use { r -> r.next(); assertEquals(1, r.getInt(1)) }
                }
                connection
            }
            readPage(c, member, config.groupId, emptyMap(), ReadGroup(subscription, true), 500, MIB)
        }
        assertEquals(2, attempts)
        assertEquals(0L, page!!.records.single().single().offset)
    }

    @Test fun `interrupt before handoff preserves progress through an entirely empty interval`() {
        state { deleteRetention = ZERO }
        put(item("gone", null))
        rotate()
        steps(3)
        val reader = Consumption(source, ConsumerConfig("interrupted") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
        }, subscription)
        try {
            reader.fetch() // interrupt between the completed statement and delivery
            reader.fetch()
            val batch = reader.deliver()
            assertTrue(batch.isEmpty())
            assertEquals(1L, batch.ends[TopicPartition(topic, 0)]?.end)
            assertEquals("0", scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
            reader.commit(batch)
            reader.snapshot()
            assertTrue(reader.view.caughtUp(TopicPartition(topic, 0)))
        } finally { reader.leave() }
    }
}
