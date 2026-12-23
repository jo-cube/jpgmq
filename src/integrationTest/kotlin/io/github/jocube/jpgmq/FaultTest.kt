package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.postgresql.PGConnection
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

internal fun oneSlot(source: DataSource, customize: HikariConfig.() -> Unit = {}): HikariDataSource =
    HikariDataSource(HikariConfig().apply {
        dataSource = source
        maximumPoolSize = 1
        minimumIdle = 0
        connectionTimeout = 800
        customize()
    })

internal class FaultTest : StorageFixture() {
    private val item get() = PublishRecord(topic, byteArrayOf(1), partition = 0)
    private fun count() = scalar("SELECT count(*) FROM jpgmq.messages_events").toInt()

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `lost reply after real commit or rollback reports unknown without retry`(commit: Boolean) {
        val fault = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (!commit) connection.autoCommit = false
                statement.executeQuery().close()
                if (!commit) connection.rollback()
                throw SQLException("reply lost", "08006")
            }
        }
        Publisher(fault).use { p ->
            val failure = assertThrows(PublicationException::class.java) { p.publish(item) }
            assertEquals(PublicationOutcome.UNKNOWN, failure.outcome)
        }
        assertEquals(1, fault.calls.get())
        assertEquals(if (commit) 1 else 0, count())
        assertEquals(count().toLong(), Publisher(source).use { it.publish(item).offset })
    }

    @Test fun `deferred rejection at implicit commit is known rolled back`() {
        db.execute("""
            CREATE FUNCTION reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'rollback' USING ERRCODE='23514'; END $$;
            CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON jpgmq.log_${topic.id}_0
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION reject_commit()
        """)
        Publisher(source).use { p ->
            val error = assertThrows(PublicationException::class.java) { p.publish(item) }
            assertEquals(PublicationOutcome.NOT_COMMITTED, error.outcome)
        }
        assertEquals(0, count())
    }

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `disconnect before or during dispatch does not consume offsets`(before: Boolean) {
        val entered = CountDownLatch(1)
        var pid = 0
        fun kill() = db.executeAsAdmin("SELECT pg_terminate_backend($pid,5000)")
        val fault = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                pid = raw.unwrap(PGConnection::class.java).backendPID
                entered.countDown()
                if (before) {
                    kill()
                    raw.close()
                }
                return raw
            }
        }
        Publisher(fault).use { p ->
            source.connection.use { gate ->
                gate.autoCommit = false
                gate.createStatement().use { it.execute("SELECT * FROM jpgmq.heads FOR UPDATE") }
                val receipt = p.send(item)
                entered.pass()
                try {
                    if (!before) {
                        waitForBlocker(gate)
                        kill()
                    }
                    val error = assertThrows(ExecutionException::class.java) { receipt.get(6, SECONDS) }
                    assertEquals(if (before) PublicationOutcome.NOT_COMMITTED else PublicationOutcome.UNKNOWN,
                        (error.cause as PublicationException).outcome)
                } finally { gate.rollback() }
            }
        }
        assertEquals(0, count())
        assertEquals(0L, Publisher(source).use { it.publish(item).offset })
    }

    @Test fun `defaults refused clearly and returned unchanged`() {
        for (mode in listOf("autoCommit", "writable", "READ COMMITTED")) {
            oneSlot(source) {
                when (mode) {
                    "autoCommit" -> isAutoCommit = false
                    "writable" -> isReadOnly = true
                    else -> transactionIsolation = "TRANSACTION_REPEATABLE_READ"
                }
            }.use { pool ->
                fun settings() = pool.connection.use { listOf(it.autoCommit, it.isReadOnly, it.transactionIsolation) }
                val initial = settings()
                Publisher(pool).use { p ->
                    val failure = assertThrows(PublicationException::class.java) { p.publish(item) }
                    assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
                    assertTrue(failure.message!!.contains(mode), failure.message)
                }
                assertEquals(initial, settings())
            }
        }
        assertEquals(0, count())
    }

    @Test fun `checkout failure and exhausted pool do not poison later work`() {
        oneSlot(source).use { pool ->
            val fail = AtomicBoolean(true)
            Publisher(object : DataSource by pool {
                override fun getConnection(): Connection {
                    check(!fail.getAndSet(false)) { "pool failure" }
                    return pool.connection
                }
            }).use { p ->
                pool.connection.use {
                    repeat(2) {
                        val error = assertThrows(ExecutionException::class.java) { p.send(item).get(5, SECONDS) }
                        assertEquals(PublicationOutcome.NOT_COMMITTED, (error.cause as PublicationException).outcome)
                    }
                }
                assertEquals(0L, p.publish(item).offset)
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `cleanup is retried without masking acknowledgement or rejection`(reject: Boolean) {
        val closes = AtomicInteger()
        val fault = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (reject) throw SQLException("no insert", "23514")
                return statement.executeQuery()
            }
            override fun release(connection: Connection) {
                if (closes.incrementAndGet() == 1) error("close failed")
                connection.close()
                throw AssertionError("release failed again")
            }
        }
        Publisher(fault).use { p ->
            if (reject) {
                val failure = assertThrows(PublicationException::class.java) { p.publish(item) }
                assertEquals("23514", failure.sqlState)
                assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
            } else assertEquals(0L, p.publish(item).offset)
        }
        assertEquals(2, closes.get())
        assertEquals(if (reject) 0 else 1, count())
    }

    @Test fun `lock timeout is a rejection and consumes nothing`() {
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT * FROM jpgmq.heads WHERE partition_id=0 FOR UPDATE") }
            oneSlot(source) { connectionInitSql = "SET lock_timeout='100ms'" }.use { pool ->
                Publisher(pool).use { p ->
                    val error = assertThrows(PublicationException::class.java) { p.publish(item) }
                    assertEquals("55P03", error.sqlState)
                    assertEquals(0, count())
                    gate.rollback()
                    assertEquals(0L, p.publish(item).offset)
                    assertEquals(PublicationOutcome.NOT_COMMITTED, error.outcome)
                }
            }
        }
    }

    @Test fun `a result decoding error after commit is never a server rejection`() {
        val fault = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val rows = statement.executeQuery()
                return object : ResultSet by rows {
                    override fun getLong(columnIndex: Int): Long = throw SQLException("local conversion", "22003")
                }
            }
        }
        Publisher(fault).use { p ->
            val error = assertThrows(PublicationException::class.java) { p.publish(item) }
            assertEquals(1, count())
            assertEquals("22003", error.sqlState)
            assertEquals(PublicationOutcome.UNKNOWN, error.outcome)
        }
    }

    @Test fun `resource rejection differs from uncertain completion`() {
        for (state in listOf("40003", "08007", "57P01", "25P04", "ZZ999", null, "53100")) {
            val e = executionFailure(SQLException("injected", state))
            assertEquals(if (state == "53100") PublicationOutcome.NOT_COMMITTED else PublicationOutcome.UNKNOWN, e.outcome, state)
        }
    }
}
