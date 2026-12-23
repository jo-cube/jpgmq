package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.time.Duration.ZERO

internal class CompactReadTest : CompactFixture() {
    private fun reader(bytes: Int, limit: Int = 500) = Consumer(source, ConsumerConfig("workers") {
        autoOffsetReset = AutoOffsetReset.EARLIEST
        fetchMaxBytes = bytes
        maxPollRecords = limit
    }).also { it.subscribe(topic) }

    @Test fun `sparse starts and an empty suffix are acknowledged with effects`() {
        state { deleteRetention = ZERO }
        put(item("a"), item("a", "v"), item("b", null))
        rotate()
        steps(3)
        reader(MIB).use { c ->
            val batch = c.poll(ZERO)
            assertEquals(1L, batch.single().offset)
            assertEquals(0L, batch.starts[0])
            assertEquals(3L, batch.ends[0])
            c.commit(batch) { it.createStatement().use { s -> s.execute("SELECT 1") } }
            assertEquals("3", scalar("SELECT position FROM jpgmq.assignments"))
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
            c.seek(0, 3)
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
            assertEquals("0", scalar("SELECT position FROM jpgmq.assignments"))
        }
    }
}
