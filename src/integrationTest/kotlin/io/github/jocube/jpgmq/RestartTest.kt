package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.SQLException
import java.time.Duration.ZERO

internal open class RestartTest : CompactFixture() {
    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a restart reply at unchanged and changed positions needs the durable restart count`(advanced: Boolean) {
        state()
        put(item("first"))
        db.execute("CREATE TABLE effects(v int)")
        for (stored in listOf(false, true)) {
            db.execute("INSERT INTO effects VALUES (1)")
            val pool = CommitFault(source)
            consumer(pool, "restart-$stored").use { c ->
                val batch = c.poll(ZERO)
                if (advanced) c.commit(batch)
                pool.commit = stored
                var calls = 0
                val result = runCatching {
                    c.seekToBeginning(TopicPartition(topic, 0)) { connection ->
                        calls++
                        connection.createStatement().use { it.execute("DELETE FROM effects") }
                    }
                }
                assertEquals(1, calls)
                if (stored) result.getOrThrow() else {
                    val failure = assertInstanceOf(CommitException::class.java, result.exceptionOrNull())
                    assertEquals(WriteOutcome.NOT_COMMITTED, failure.outcome)
                }
                assertEquals(if (!stored && advanced) "1" else "0", scalar(
                    "SELECT position FROM jpgmq.consumer_lag WHERE topic='state' AND group_name='restart-$stored'",
                ))
                assertEquals(if (stored) "0" else "1", scalar("SELECT count(*) FROM effects"))
                assertEquals(if (stored) "1" else "0", scalar("SELECT sum(restarts) FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
            }
            db.execute("DELETE FROM effects")
        }
    }

    @Test fun `block failure transaction escape and killed session keep the old state and position`() {
        state()
        put(item("a"))
        db.execute("CREATE TABLE effects(v int); INSERT INTO effects VALUES(1)")
        consumer().use { c ->
            c.commit(c.poll(ZERO))
            for (mode in listOf("throw", "commit", "rollback", "kill")) {
                val failure = runCatching {
                    c.seekToBeginning(TopicPartition(topic, 0)) { connection ->
                        connection.createStatement().use { s ->
                            s.execute("DELETE FROM effects")
                            when (mode) {
                                "throw" -> error("boom")
                                "commit" -> connection.commit()
                                "rollback" -> s.execute("ROLLBACK")
                                "kill" -> s.execute("SELECT pg_terminate_backend(pg_backend_pid())")
                            }
                        }
                    }
                }.exceptionOrNull()
                assertNotNull(failure)
                if (mode == "kill") assertInstanceOf(SQLException::class.java, failure)
                assertEquals("1/0", scalar("SELECT position||'/'||restarts FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
                assertEquals("1", scalar("SELECT count(*) FROM effects"))
            }
            c.seekToBeginning(TopicPartition(topic, 0)) { it.createStatement().use { s -> s.execute("DELETE FROM effects") } }
            assertEquals("0/1", scalar("SELECT position||'/'||restarts FROM jpgmq.assignments WHERE topic_id=${topic.id}"))
            assertEquals("0", scalar("SELECT count(*) FROM effects"))
            assertEquals(0L, c.poll(ZERO).single().offset)
        }
    }

    @Test fun `forgotten first marker expires repeatedly until new bounds are saved`() {
        state { deleteRetention = ZERO }
        consumer().use { c ->
            c.poll(ZERO)
            repeat(2) { index ->
                put(item("x", null))
                rotate()
                steps(3)
                repeat(2) {
                    val expired = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
                    assertEquals(index + 1L, expired.until)
                }
                c.seekToBeginning(TopicPartition(topic, 0))
                val empty = c.poll(ZERO)
                assertTrue(empty.isEmpty())
                c.commit(empty) { it.createStatement().use { s -> s.execute("SELECT 1") } }
                assertEquals(index + 1L, scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${topic.id}").toLong())
            }
        }
    }
}
