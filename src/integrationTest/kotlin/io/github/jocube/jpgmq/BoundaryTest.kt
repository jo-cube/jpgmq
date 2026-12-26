package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration.ZERO

internal class BoundaryTest : StorageFixture() {
    override val policy = CleanupPolicy.COMPACT
    private val first get() = TopicPartition(topic, 0)
    private fun counters() = db.query("SELECT restarts FROM jpgmq.assignments ORDER BY topic_id,partition_id")

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a lost commit reply compares each partition with its own previous restart count`(store: Boolean) {
        val fault = CommitFault(source)
        db.execute("CREATE TABLE cleared(v int)")
        consumer(fault).use { c ->
            c.poll(ZERO)
            c.seekToBeginning(first)
            c.seekToBeginning(first)
            val all = c.assignment()
            fault.commit = store
            var calls = 0
            val result = runCatching {
                c.seekToBeginning(all) { tx ->
                    calls++
                    tx.createStatement().use { it.execute("INSERT INTO cleared VALUES(1)") }
                }
            }
            if (store) result.getOrThrow()
            else assertEquals(WriteOutcome.NOT_COMMITTED, assertInstanceOf(CommitException::class.java, result.exceptionOrNull()).outcome)
            assertEquals(1, calls)
            assertEquals(if (store) listOf("3", "1", "1", "1") else listOf("2", "0", "0", "0"), counters())
            assertEquals(if (store) "1" else "0", scalar("SELECT count(*) FROM cleared"))
        }
    }

    @Test fun `time and compacted boundaries sample all targets in a single trip and recover without a target reply`() {
        val log = create(TopicConfig("stream", 2))
        publish(2)
        Publisher(source).use { it.publish(PublishRecord(log, null, byteArrayOf(1), partition = 1)) }
        val pool = object : Intercept(source) {
            var lose = false
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (lose && "boundary_seek=" in statement.toString()) {
                    lose = false
                    statement.executeQuery().close()
                    throw SQLException("Missing reply", "08006")
                }
                return statement.executeQuery()
            }
        }
        Consumer(pool, ConsumerConfig("g") { automaticCleanup = false }).use { c ->
            c.subscribe(listOf(topic, log))
            c.poll(ZERO)
            val all = c.assignment()
            for (lose in listOf(false, true)) {
                pool.calls.set(0)
                pool.lose = lose
                c.seekToBeginning(all + first)
                assertEquals(if (lose) 2 else 1, pool.calls.get())
                assertEquals(3, c.poll(ZERO).size)
                pool.calls.set(0)
                pool.lose = lose
                c.seekToEnd(all)
                assertEquals(if (lose) 2 else 1, pool.calls.get())
                assertTrue(c.poll(ZERO).isEmpty())
                assertFalse(c.isCaughtUp())
            }
            assertEquals(List(6) { "2" }, counters())
        }
    }

    @Test fun `a failing block or loss of any requested partition rolls back the entire restart`() {
        db.execute("CREATE TABLE cleared(n int)")
        consumer().use { c ->
            c.poll(ZERO)
            val all = c.assignment()
            for (lose in listOf(false, true)) {
                val error = runCatching {
                    c.seekToBeginning(all) { tx ->
                        tx.createStatement().use { it.execute("INSERT INTO cleared VALUES (0)") }
                        if (!lose) error("stop")
                        db.execute("UPDATE jpgmq.assignments SET generation=generation+1 WHERE partition_id=2")
                    }
                }.exceptionOrNull()
                if (lose) assertInstanceOf(CommitException::class.java, error)
                else assertInstanceOf(IllegalStateException::class.java, error)
                assertEquals(List(4) { "0" }, counters())
                assertEquals("0", scalar("SELECT count(*) FROM cleared"))
            }
            assertThrows(CommitException::class.java) { c.seekToEnd(all) }
            assertThrows(CommitException::class.java) { c.seekToBeginning(all) }
            assertEquals(List(4) { "0" }, counters())
        }
    }
}
