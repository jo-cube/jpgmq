package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal const val MANUAL_PASS = "CALL jpgmq.maintain(0, 7500, false, '{}', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)"

internal fun StorageFixture.due() {
    db.execute("UPDATE jpgmq.topics SET next_run='-infinity',opened_at=clock_timestamp()-interval '30 days' WHERE id=${topic.id}")
}

internal fun StorageFixture.rotate() {
    due()
    repeat((topic.config.partitions + 255) / 256 + 2) { assertEquals(topic.id, maintain(source)) }
}

internal fun StorageFixture.expire(n: Int) {
    db.execute("UPDATE jpgmq.segments SET closed_at=clock_timestamp()-interval '10 days' WHERE number=$n AND topic_id=${topic.id}")
}

internal class MaintenanceTest : StorageFixture() {
    @Test fun `move bounded groups of heads past a blocker then revisit before closure`() {
        topic = create(TopicConfig("wide", 1000) { segments = 3 })
        publish()
        due()
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM jpgmq.heads WHERE topic_id=${topic.id} AND partition_id=0 FOR UPDATE") }
            repeat(2) { assertEquals(topic.id, maintain(source)) }
            fun moved() = scalar("SELECT count(*) FROM jpgmq.heads WHERE topic_id=${topic.id} AND segment=1").toInt()
            assertEquals(256, moved())
            repeat(4) { assertEquals(topic.id, maintain(source)) }
            assertEquals(999, moved())
            assertEquals("partition 0", scalar("SELECT blocked_on FROM jpgmq.topics WHERE id=${topic.id}"))
            gate.rollback()
        }
        due()
        repeat(2) { assertEquals(topic.id, maintain(source)) }
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NOT NULL"))
    }

    private val log get() = "jpgmq.log_${topic.id}"
    private fun current() = scalar("SELECT first_segment||'/'||write_segment FROM jpgmq.topics WHERE id=${topic.id}")

    @Test fun `idle topics stay idle and a held publisher stops several attempted rotations`() {
        due()
        assertNull(maintain(source))
        publish()
        source.connection.use { gate ->
            gate.autoCommit = false
            Publisher(source).use { it.publish(gate, listOf(PublishRecord(topic, null, null, partition = 3))) }
            repeat(3) { assertEquals(topic.id, maintain(source)) }
            assertEquals("partition 3", scalar("SELECT blocked_on FROM jpgmq.topics WHERE blocked_since IS NOT NULL"))
            publish()
            repeat(3) {
                due()
                maintain(source)
                assertEquals("0/1", current())
                assertEquals("1", scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NULL"))
            }
            gate.commit()
        }
        due()
        maintain(source)
        maintain(source)
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NOT NULL"))
        assertEquals("2", scalar("SELECT count(*) FROM ${log}_0"))
        assertEquals("1", scalar("SELECT count(*) FROM ${log}_1"))
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.topics WHERE blocked_since IS NOT NULL"))
        rotate()
        assertEquals("0/2", current())
    }

    @Test fun `even a backwards clock and a busy oldest leaf cannot empty a younger segment first`() {
        val last = topic.slots - 1
        repeat(last) { publish(); rotate() }
        assertEquals("0/$last", current())
        assertTrue(scalar("SELECT blocked_on FROM jpgmq.topics").contains("segment 0"))
        expire(1)
        db.execute("UPDATE jpgmq.segments SET closed_at=clock_timestamp()+interval '1 hour' WHERE number=0")
        assertNull(maintain(source))
        assertEquals(last.toString(), scalar("SELECT count(*) FROM $log"))
        expire(0)
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT * FROM $log") }
            maintain(source)
            assertEquals("0/$last", current())
            assertEquals("${log}_0", scalar("SELECT blocked_on FROM jpgmq.topics WHERE attempts=1"))
            assertEquals("1", scalar("SELECT count(*) FROM ${log}_1"))
            gate.rollback()
        }
        due()
        maintain(source)
        assertEquals("1/$last", current())
        maintain(source)
        assertEquals("2/$last", current())
        assertEquals((last - 2).toString(), scalar("SELECT count(*) FROM $log"))
    }

    @Test fun `open readers force bounded cleanup and another publisher can still use the active leaf`() {
        publish()
        rotate()
        expire(0)
        maintainWithOpenReader()
        assertEquals("0/1", current())
        due()
        maintain(source)
        assertEquals("1/1", current())
        assertEquals("1", scalar("SELECT count(*) FROM $log"))
    }

    private fun maintainWithOpenReader() = source.connection.use { gate ->
        gate.autoCommit = false
        gate.createStatement().use { it.execute("SELECT * FROM $log") }
        db.execute("UPDATE jpgmq.topics SET attempts=10,blocked_on='${log}_0'")
        source.connection.use { observer ->
            observer.createStatement().use { s ->
                Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                    val waiting = tasks.submit<Long?> { maintain(source) }
                    eventually {
                        s.executeQuery("SELECT EXISTS (SELECT FROM pg_locks WHERE mode='AccessExclusiveLock' AND NOT granted " +
                            "AND relation='${log}_0'::regclass)").use { r -> r.next(); r.getBoolean(1) }
                    }
                    val later = tasks.submit { db.query("SELECT count(*) FROM $log") }
                    publish()
                    assertEquals(topic.id, waiting.get(5, SECONDS))
                    later.get(5, SECONDS)
                }
            }
        }
        gate.rollback()
    }

    @Test fun `a delayed pass after a full ring wrap never empties the reused table`() {
        source.connection.use { delayed ->
            delayed.autoCommit = false
            delayed.createStatement().use { s ->
                publish()
                rotate()
                expire(0)
                s.execute("SELECT first_segment FROM jpgmq.topics")
                maintain(source)
                repeat(topic.slots - 1) {
                    publish()
                    rotate()
                    expire(it + 1)
                    maintain(source)
                }
                publish()
                assertEquals("${topic.slots}/${topic.slots}", current())
                s.execute(MANUAL_PASS)
                delayed.commit()
                assertEquals("1", scalar("SELECT count(*) FROM ${log}_0 WHERE base_offset=${topic.slots}"))
            }
        }
    }

    @Test fun `topic contention skips the guard and failed emptying backs off without stopping other topics`() {
        publish()
        rotate()
        expire(0)
        source.connection.use { c ->
            c.autoCommit = false
            c.createStatement().use { it.execute("SELECT FROM jpgmq.topics FOR UPDATE") }
            assertNull(maintain(source))
            c.rollback()
        }
        db.execute("ALTER TABLE ${log}_0 RENAME TO unavailable")
        maintain(source)
        assertTrue(scalar("SELECT last_error FROM jpgmq.topics").startsWith("42P01"))
        assertNull(maintain(source))
        val other = create(TopicConfig("other", 1))
        Publisher(source).use { it.publish(PublishRecord(other, null)) }
        db.execute("UPDATE jpgmq.topics SET opened_at=clock_timestamp()-interval '30 days' WHERE id=${other.id}")
        assertEquals(other.id, maintain(source, topic.id))
        db.execute("ALTER TABLE jpgmq.unavailable RENAME TO log_${topic.id}_0")
        due()
        maintain(source)
        assertEquals("1/1", current())
        assertEquals("t", scalar("SELECT last_error IS NULL FROM jpgmq.topics WHERE id=${topic.id}"))
    }

    @Test fun `two workers drain a topic and close while idle`() {
        publish()
        due()
        Maintenance(source, MaintenanceConfig { interval = Duration.ofMillis(50) }).use {
            Maintenance(object : javax.sql.DataSource by source {}, MaintenanceConfig { interval = Duration.ofMillis(50) }).use {
                eventually { scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NOT NULL") == "1" }
            }
        }
        assertEquals("0/1", current())
        source.assertReleased()
    }

    @Test fun `truncate between polls reports the whole missing interval even when a delivered prefix is committed later`() {
        publish()
        consumer(limit = 1).use { c ->
            val batch = c.poll(ZERO)
            repeat(2) { publish() }
            rotate()
            expire(0)
            maintain(source)
            c.commit(batch)
            val error = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(1L, error.from)
            assertEquals(3L, error.until)
        }
    }
}
