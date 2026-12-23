package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.postgresql.PGConnection
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

internal class LoanHandoffIntegrationTest : StorageFixture() {
    private val item get() = PublishRecord(topic, byteArrayOf(1), partition = 0)

    @ParameterizedTest @CsvSource("true,true", "true,false", "false,true", "false,false")
    fun `shutdown during hidden commit reply waits without aborting owner`(pooled: Boolean, lost: Boolean) {
        val pool = if (pooled) oneSlot(source) else null
        pool.use {
            val committed = CountDownLatch(1)
            val reply = CountDownLatch(1)
            val probe = object : Intercept(pool ?: source) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    val result = statement.executeQuery()
                    committed.countDown()
                    reply.pass()
                    if (lost) throw SQLException("lost", "08006")
                    return result
                }
            }
            val p = Publisher(probe)
            val receipt = p.send(item)
            committed.pass()
            try {
                assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
                val closer = Thread.startVirtualThread { p.close() }
                eventually { closer.state == Thread.State.TIMED_WAITING }
                assertFalse(receipt.isDone)
                if (pool != null) assertEquals(1, pool.hikariPoolMXBean.activeConnections)
                reply.countDown()
                assertTrue(closer.join(Duration.ofSeconds(6)))
                if (lost) {
                    val error = assertThrows(ExecutionException::class.java) { receipt.get() }
                    assertEquals(PublicationOutcome.UNKNOWN, (error.cause as PublicationException).outcome)
                } else assertEquals(0L, receipt.get().offset)
            } finally { reply.countDown(); p.close() }
            assertEquals(1, probe.calls.get())
        }
    }

    @Test fun `close after recycle never touches the next borrowers transaction even on release error`() {
        db.execute("CREATE TABLE marker(id int)")
        oneSlot(source).use { pool ->
            val recycled = CountDownLatch(1)
            val resume = CountDownLatch(1)
            val aborts = AtomicInteger()
            val closes = AtomicInteger()
            var physical: PGConnection? = null
            val probe = object : DataSource by pool {
                override fun getConnection(): Connection {
                    val raw = pool.connection
                    physical = raw.unwrap(PGConnection::class.java)
                    return object : Connection by raw {
                        override fun abort(executor: java.util.concurrent.Executor) {
                            aborts.incrementAndGet()
                            throw SQLException("abort unsupported")
                        }
                        override fun close() {
                            raw.close()
                            if (closes.incrementAndGet() == 1) {
                                recycled.countDown()
                                resume.pass()
                                error("after recycle")
                            }
                        }
                    }
                }
            }
            val p = Publisher(probe)
            val receipt = p.send(item)
            recycled.pass()
            try {
                pool.connection.use { next ->
                    assertSame(physical, next.unwrap(PGConnection::class.java))
                    next.autoCommit = false
                    next.createStatement().use { it.execute("INSERT INTO marker VALUES(1)") }
                    assertThrows(TimeoutException::class.java) { p.close(Duration.ZERO) }
                    assertEquals(0L, receipt.get().offset)
                    assertEquals("0", scalar("SELECT count(*) FROM marker"))
                    resume.countDown()
                    p.close()
                    next.commit()
                }
            } finally { resume.countDown(); p.close() }
            assertEquals(0, aborts.get())
            assertEquals(2, closes.get())
            assertEquals("1", scalar("SELECT count(*) FROM marker"))
        }
    }

    @Test fun `real lock wait deadline retains the loan until the statement finishes`() {
        oneSlot(source).use { pool ->
            val p = Publisher(pool)
            source.connection.use { gate ->
                gate.autoCommit = false
                gate.createStatement().use { it.execute("SELECT * FROM jpgmq.heads FOR UPDATE") }
                val receipt = p.send(item)
                try {
                    waitForBlocker(gate)
                    assertThrows(TimeoutException::class.java) { p.close(Duration.ZERO) }
                    val error = assertThrows(ExecutionException::class.java) { receipt.get() }
                    assertEquals(PublicationOutcome.UNKNOWN, (error.cause as PublicationException).outcome)
                    assertEquals(1, pool.hikariPoolMXBean.activeConnections)
                } finally { gate.rollback(); p.close() }
            }
            assertEquals(0, pool.hikariPoolMXBean.activeConnections)
            assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
        }
    }
}
