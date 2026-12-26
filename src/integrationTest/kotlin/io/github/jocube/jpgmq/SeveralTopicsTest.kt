package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.time.Duration.ZERO
import javax.sql.DataSource

internal class SeveralTopicsTest : StorageFixture() {
    private val state by lazy { create(TopicConfig("state", 1) { cleanupPolicy = CleanupPolicy.COMPACT }) }
    private val a get() = TopicPartition(topic, 0)
    private val b get() = TopicPartition(state, 0)

    private fun write(t: Topic, n: Int = 1) {
        Publisher(source).use { p ->
            p.publish(List(n) { PublishRecord(t, byteArrayOf(1), t.config.name.toByteArray(),
                partition = if (t.compacted) null else 0) })
        }
    }

    private fun reader(
        topics: List<Topic> = listOf(state, topic),
        pool: DataSource = source,
        limit: Int = 500,
        bytes: Int = MIB,
        start: AutoOffsetReset = AutoOffsetReset.EARLIEST,
    ) = Consumer(pool, ConsumerConfig("group") {
        autoOffsetReset = start
        fetchMaxBytes = bytes
        maxPollRecords = limit
    }).also { it.subscribe(topics) }

    private fun saved() = db.query("SELECT position FROM jpgmq.assignments WHERE partition_id=0 ORDER BY topic_id")

    @Test fun `subscription is copied once and equal partition numbers are distinct`() {
        write(topic)
        write(state)
        val both = mutableListOf(state, topic)
        Consumer(source, ConsumerConfig("group") { autoOffsetReset = AutoOffsetReset.EARLIEST }).use { c ->
            assertThrows(IllegalArgumentException::class.java) { c.subscribe(emptyList()) }
            assertThrows(IllegalArgumentException::class.java) { c.subscribe(listOf(topic, topic)) }
            c.subscribe(both)
            both.clear()
            assertThrows(IllegalStateException::class.java) { c.subscribe(topic) }
            val batch = c.poll(ZERO)
            assertEquals(listOf(a, b), batch.map { it.topicPartition })
            assertEquals(listOf("events", "state"), batch.map { it.value!!.decodeToString() })
            assertEquals(5, c.assignment().size)
            assertEquals("2", scalar("SELECT cardinality(topics) FROM jpgmq.members"))
            assertFalse(c.isCaughtUp())
            c.commit(batch)
            assertTrue(c.isCaughtUp())
            assertTrue(c.isCaughtUp(b))
            assertFalse(c.isCaughtUp(a))
            assertEquals(listOf("1", "1"), saved())
        }
    }

    @Test fun `mixed effects roll back together on a single fence and a lost write reply resolves both`() {
        write(topic)
        write(state)
        db.execute("CREATE TABLE applied(v int)")
        val pool = LostReplies(source)
        reader(pool = pool).use { c ->
            val batch = c.poll(ZERO)
            assertEquals(2, batch.size)
            assertThrows(CommitException::class.java) {
                c.commit(batch) {
                    it.createStatement().use { s -> s.execute("INSERT INTO applied VALUES (1)") }
                    db.execute("UPDATE jpgmq.assignments SET generation=generation+1 WHERE topic_id=${state.id}")
                }
            }
            assertEquals("0", scalar("SELECT count(*) FROM applied"))
            assertEquals(listOf("0", "0"), saved())
            val replay = c.poll(ZERO)
            assertEquals(2, replay.size)
            pool.loseWrite = true
            c.commit(replay)
            assertFalse(pool.loseWrite)
            assertEquals(listOf("1", "1"), saved())
            write(topic)
            write(state)
            c.commit(c.poll(ZERO)) { it.createStatement().use { s -> s.execute("INSERT INTO applied VALUES(2)") } }
            assertEquals("2", scalar("SELECT v FROM applied"))
            assertEquals(listOf("2", "2"), saved())
        }
    }

    @Test fun `seeking one topic preserves the buffered suffix of the other`() {
        write(topic, 2)
        write(state, 2)
        val pool = Intercept(source)
        reader(pool = pool, limit = 1).use { c ->
            c.commit(c.poll(ZERO))
            c.seekToEnd(a)
            pool.calls.set(0)
            val next = c.poll(ZERO)
            assertEquals(b, next.single().topicPartition)
            assertEquals(0, pool.calls.get())
            c.commit(next) { }
            assertEquals(listOf("2", "1"), saved())
        }
    }

    @Test fun `an empty interval handed over before effects cannot invalidate a real delivery elsewhere`() {
        val other = create(TopicConfig("deleted", 4) { cleanupPolicy = CleanupPolicy.COMPACT })
        db.execute("""
            UPDATE jpgmq.heads SET next_offset=1 WHERE topic_id=${other.id} AND partition_id=3;
            UPDATE jpgmq.floors SET compacted_to=1,forgotten_to=1 WHERE topic_id=${other.id} AND partition_id=3
        """)
        write(topic)
        reader(listOf(topic, other)).use { holder ->
            val batch = holder.poll(ZERO)
            assertEquals(a, batch.single().topicPartition)
            reader(listOf(other)).use { next ->
                next.poll(ZERO)
                assertTrue(holder.poll(ZERO).isEmpty())
                assertFalse(TopicPartition(other, 3) in holder.assignment())
                holder.commit(batch) {}
                assertEquals("1", scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${topic.id} AND partition_id=0"))
            }
        }
    }

    @Test fun `one lost assignment rejects both and a stale position on the other topic is never advanced`() {
        write(topic)
        write(state)
        reader().use { c ->
            val batch = c.poll(ZERO)
            db.execute("UPDATE jpgmq.assignments SET member_id=NULL,generation=generation+1 WHERE topic_id=${state.id}")
            val failure = assertThrows(CommitException::class.java) { c.commit(batch) }
            assertTrue("state partition 0" in failure.message!!, failure.message)
            assertEquals(listOf("0", "0"), saved())
            assertEquals(a, c.poll(ZERO).single().topicPartition)
        }
    }

    @Test fun `one budget rotates within and between fixed groups and skips quiet groups`() {
        val many = listOf(topic, state) + List(8) { n ->
            create(TopicConfig("extra$n", 1) { if (n == 7) cleanupPolicy = CleanupPolicy.COMPACT_DELETE })
        }
        val pool = Intercept(source)
        reader(many.reversed(), pool, bytes = 1).use { c ->
            assertTrue(c.poll(ZERO).isEmpty())
            assertTrue(c.isCaughtUp())
            pool.calls.set(0)
            assertTrue(c.poll(ZERO).isEmpty())
            assertEquals(1, pool.calls.get())
            val active = listOf(topic, state, many.last())
            repeat(4) { write(topic) }
            for (t in active.drop(1)) write(t)
            pool.calls.set(0)
            val seen = List(3) { c.poll(ZERO).single().topicPartition.topic }
            assertEquals(active.toSet(), seen.toSet())
            assertEquals(4, pool.calls.get())
            pool.calls.set(0)
            c.commit()
            assertEquals(1, pool.calls.get())
        }
    }

    @Test fun `expiry loss and a locked hole identify the topic and leave the neighbour readable`() {
        reader().use { c ->
            c.poll(ZERO)
            write(topic)
            write(state)
            db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(a, gap.topicPartition)
            c.seek(a, gap.until)
            c.seek(a, 9)
            assertEquals(a, assertThrows(DataLossException::class.java) { c.poll(ZERO) }.topicPartition)
            c.seekToEnd(a)
            assertEquals(b, c.poll(ZERO).single().topicPartition)
            c.commit()
            write(topic)
            db.execute("UPDATE jpgmq.heads SET next_offset=2 WHERE topic_id=${state.id}")
            val hole = assertThrows(SQLException::class.java) { c.poll(ZERO) }
            assertTrue("state partition 0 missing log offset 1" in hole.message!!, hole.message)
            db.execute("UPDATE jpgmq.heads SET next_offset=1 WHERE topic_id=${state.id}")
            assertEquals(a, c.poll(ZERO).single().topicPartition)
        }
    }

    @Test fun `a busy time based group cannot hide a restarted idle compacted partition`() {
        val logs = List(3) { create(TopicConfig("stream$it", 1)) }
        val topics = listOf(topic) + logs + state
        repeat(3) { write(topic) }
        reader(topics, bytes = 1).use { c ->
            c.commit(c.poll(ZERO))
            assertTrue(c.isCaughtUp(b))
            c.seekToBeginning(b) {}
            val next = c.poll(ZERO)
            assertEquals(a, next.single().topicPartition)
            assertTrue(c.isCaughtUp(b))
            assertTrue(c.isCaughtUp())
        }
    }

    @Test fun `new members add and drop a topic without resetting existing positions`() {
        write(topic)
        write(state)
        reader(listOf(topic)).use { old ->
            old.commit(old.poll(ZERO))
            reader(start = AutoOffsetReset.LATEST).use { fresh ->
                assertTrue(fresh.poll(ZERO).isEmpty())
                assertEquals(listOf("1", "1"), saved())
                assertTrue(b in fresh.assignment())
                assertTrue(old.assignment().none { it.topic == state })
                old.close()
                write(state)
                fresh.commit(fresh.poll(ZERO))
                assertEquals(5, fresh.assignment().size)
            }
        }
        reader(listOf(topic)).use { old ->
            old.poll(ZERO)
            assertEquals("1", scalar("SELECT count(*) FROM jpgmq.assignments WHERE member_id IS NULL"))
            assertEquals(listOf("1", "2"), saved())
        }
    }
}
