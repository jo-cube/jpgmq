package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.time.Duration.ZERO
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class DeleteGroupTest : StorageFixture() {
    private val whole = "SELECT jpgmq.delete_group('workers')"
    private val part = "SELECT jpgmq.delete_group('workers','events')"
    private val identity = "SELECT id FROM jpgmq.groups WHERE name='workers'"

    @Test fun `even a partial reset requires the whole group to stop and preserves the other topic`() {
        publish(3)
        consumer().use { it.commit(it.poll(ZERO)) }
        val id = scalar(identity)
        topic = create(TopicConfig("other", 1))
        publish(2)
        consumer().use { c ->
            c.commit(c.poll(ZERO))
            for (sql in listOf(part, whole)) assertEquals("55006", assertThrows(SQLException::class.java) { db.execute(sql) }.sqlState)
        }
        assertEquals("42704", assertThrows(SQLException::class.java) { db.execute("SELECT jpgmq.delete_group('workers','absent')") }.sqlState)
        db.execute(part)
        assertEquals(id, scalar(identity))
        assertEquals(listOf("other:2"), db.query("SELECT topic||':'||position FROM jpgmq.consumer_lag"))
        topic = Jpgmq.openTopic(source, "events")
        consumer().use { c -> assertEquals(listOf(0L, 1L, 2L), c.poll(ZERO).map { it.offset }) }
        db.execute(whole)
        assertEquals("42704", assertThrows(SQLException::class.java) { db.execute(whole) }.sqlState)
        consumer(start = AutoOffsetReset.LATEST).use { c ->
            assertTrue(c.poll(ZERO).isEmpty())
            assertNotEquals(id, scalar(identity))
            publish()
            assertEquals(3L, c.poll(ZERO).single().offset)
        }
    }

    @Test fun `a suspended member cannot save an old batch or carry positions across deletion`() {
        publish(3)
        consumer(limit = 1).use { c ->
            c.commit(c.poll(ZERO))
            val pending = c.poll(ZERO)
            val id = scalar(identity)
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            db.execute(whole)
            for (table in listOf("groups", "members", "assignments")) assertEquals("0", scalar("SELECT count(*) FROM jpgmq.$table"))
            assertThrows(CommitException::class.java) { c.commit(pending) }
            assertEquals(0L, c.poll(ZERO).single().offset)
            assertNotEquals(id, scalar(identity))
        }
    }

    @Test fun `a renewal that commits during deletion is seen after the wait`() {
        Membership(source, ConsumerConfig("workers"), subscription).join()
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val deletion = source.transaction { c ->
                c.createStatement().use { it.execute("UPDATE jpgmq.members SET lease_until='infinity'") }
                tasks.submit<String> { assertThrows(SQLException::class.java) { db.execute(whole) }.sqlState }.also { waitForBlocker(c) }
            }
            assertEquals("55006", deletion.get(5, SECONDS))
        }
        db.execute("UPDATE jpgmq.members SET server_started='-infinity'")
        db.execute(whole)
    }

    @Test fun `deletion holds the group lock before waiting for members`() {
        Membership(source, ConsumerConfig("workers"), subscription).join()
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val deletion = source.transaction { owner ->
                owner.createStatement().use { it.execute("SELECT * FROM jpgmq.members FOR UPDATE") }
                val waiting = tasks.submit { db.execute(whole) }
                waitForBlocker(owner)
                // A join takes this lock first. Letting it in here could deadlock on the member.
                val blocked = assertThrows(SQLException::class.java) { db.execute("$identity FOR NO KEY UPDATE NOWAIT") }
                assertEquals("55P03", blocked.sqlState)
                waiting
            }
            deletion.get(5, SECONDS)
        }
    }

    @Test fun `a join behind the group lock creates a fresh group`() {
        publish()
        consumer().use { it.commit(it.poll(ZERO)) }
        val id = scalar(identity)
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            consumer().use { c ->
                val first = source.transaction { owner ->
                    owner.createStatement().use { it.execute(whole) }
                    tasks.submit<Long> { c.poll(ZERO).single().offset }.also { waitForBlocker(owner) }
                }
                assertEquals(0L, first.get(5, SECONDS))
                assertNotEquals(id, scalar(identity))
            }
        }
    }
}
