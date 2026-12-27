package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.postgresql.util.PSQLException
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration.ZERO
import java.util.concurrent.CompletionException
import javax.sql.DataSource

internal class CompactEffectsTest : EffectsTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class EffectsTest : StorageFixture() {
    @BeforeEach fun effects() {
        db.execute("CREATE TABLE effects (n int primary key)")
        publish(2)
    }

    private fun Connection.insert(n: Int = 1) = createStatement().use { it.executeUpdate("INSERT INTO effects VALUES ($n)") }
    private fun count() = scalar("SELECT count(*) FROM effects").toInt()
    private fun position() = scalar("SELECT sum(position) FROM jpgmq.assignments WHERE topic_id=${topic.id}").toLong()

    @Test fun `empty effects without skips leave earlier deliveries outstanding and valid`() {
        val pool = Intercept(source)
        consumer(pool).use { c ->
            val earlier = c.poll(ZERO)
            assertEquals(2, earlier.size)
            val empty = c.poll(ZERO)
            assertTrue(empty.isEmpty())
            val calls = pool.calls.get()
            c.commit(empty) { fail<Unit>("empty effects ran") }
            assertEquals(calls, pool.calls.get())
            assertEquals(0L, position())
            c.commit(earlier) { it.insert() }
            assertEquals(2L, position())
            assertEquals(1, count())
        }
    }

    @Test fun `application writes and publishing share the transaction and one connection`() {
        HikariDataSource(HikariConfig().apply {
            dataSource = source
            maximumPoolSize = 1
            connectionTimeout = 2000
        }).use { pool ->
            val thread = Thread.currentThread()
            val result = create(TopicConfig("result", 1))
            Publisher(pool).use { producer ->
                consumer(pool).use { c ->
                    var leaked: Connection? = null
                    fun write(connection: Connection) {
                        assertSame(thread, Thread.currentThread())
                        assertFalse(connection.autoCommit)
                        connection.insert()
                        producer.publish(connection, listOf(PublishRecord(result, null)))
                        leaked = connection
                    }
                    val a = c.poll(ZERO)
                    assertThrows(IllegalArgumentException::class.java) {
                        c.commit(a) { write(it); throw IllegalArgumentException("abandon") }
                    }
                    assertEquals(0, count())
                    assertEquals(0L, position())
                    assertEquals("0", scalar("SELECT count(*) FROM jpgmq.log_${result.id}"))
                    assertThrows(IllegalStateException::class.java) { leaked!!.createStatement() }
                    val b = c.poll(ZERO)
                    c.commit(b, ::write)
                    assertEquals(1, count())
                    assertEquals(2L, position())
                    assertEquals("1", scalar("SELECT count(*) FROM jpgmq.log_${result.id}"))
                    assertThrows(CommitException::class.java) { c.commit(b) { fail<Unit>("duplicate ran") } }
                    assertTrue(c.poll(ZERO).isEmpty())
                }
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `block failures preserve the original driver exception`(seek: Boolean) {
        consumer().use { c ->
            val batch = c.poll(ZERO)
            lateinit var duplicate: PSQLException
            val block = ConsumerEffects { connection ->
                connection.insert()
                duplicate = assertThrows(PSQLException::class.java) { connection.insert() }
                throw duplicate
            }
            val error = assertThrows(SQLException::class.java) {
                if (seek) c.seekToBeginning(TopicPartition(topic, 0), block) else c.commit(batch, block)
            }
            assertSame(duplicate, error)
            assertEquals("effects_pkey", duplicate.serverErrorMessage!!.constraint)
            assertEquals(0, count())
            assertEquals(0L, position())
        }
    }

    @Test fun `block failures keep their identity even when completion exceptions have no cause`() {
        consumer().use { c ->
            for (cause in listOf(null, IllegalStateException("inner"))) {
                val batch = c.poll(ZERO)
                val error = CompletionException(cause)
                assertSame(error, runCatching { c.commit(batch) { it.insert(); throw error } }.exceptionOrNull())
                assertEquals(0, count())
                assertEquals(0L, position())
                assertEquals(WriteOutcome.NOT_COMMITTED, assertThrows(CommitException::class.java) { c.commit() }.outcome)
            }
        }
    }

    @Test fun `rollback invalidates later tokens and the next batch alone cannot skip work`() {
        consumer(limit = 1).use { c ->
            val a = c.poll(ZERO)
            val b = c.poll(ZERO)
            assertThrows(IllegalStateException::class.java) { c.commit(a) { it.insert(); error("failed") } }
            assertThrows(CommitException::class.java) { c.commit(b) { fail<Unit>("ran after failure") } }
            assertEquals(0L, c.poll(ZERO).single().offset)
            val next = c.poll(ZERO)
            assertThrows(CommitException::class.java) { c.commit(next) { fail<Unit>("skipped earlier records") } }
            assertEquals(0L, position())
            assertEquals(0, count())
            c.commit(c.poll(ZERO)) { it.insert() }
            c.commit(c.poll(ZERO)) { it.insert(2) }
            assertEquals(2, count())
        }
    }

    @Test fun `JDBC transaction controls and back references cannot escape`() {
        consumer().use { c ->
            val actions = listOf<(Connection) -> Unit>(
                { it.commit() }, { it.rollback() }, { it.autoCommit = true }, { it.close() },
                { it.createStatement().use { s -> s.connection.commit() } },
                { it.metaData.connection.rollback() }, { it.unwrap(Connection::class.java).commit() },
            )
            for (action in actions) {
                val batch = c.poll(ZERO)
                assertThrows(SQLException::class.java) { c.commit(batch) { it.insert(); action(it) } }
                assertEquals(0, count())
                assertEquals(0L, position())
            }
        }
    }

    @Test fun `SQL rollback or a swallowed database error cannot acknowledge the batch`() {
        consumer().use { c ->
            for (command in listOf("ROLLBACK", "ROLLBACK AND CHAIN", "SELECT 1/0")) {
                val a = c.poll(ZERO)
                assertThrows(SQLException::class.java) {
                    c.commit(a) { connection ->
                        connection.insert()
                        runCatching { connection.createStatement().use { it.execute(command) } }
                    }
                }
                assertEquals(0, count())
                assertEquals(0L, position())
            }
            c.commit(c.poll(ZERO)) {
                it.insert()
                val savepoint = it.setSavepoint()
                it.insert(2)
                it.rollback(savepoint)
            }
            assertEquals(1, count())
            assertEquals(2L, position())
        }
    }

    @Test fun `a stale batch is refused before the block or rolled back if ownership changes inside it`() {
        publish(p = 3)
        consumer().use { a ->
            val first = a.poll(ZERO)
            consumer().use { b ->
                db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                b.poll(ZERO)
                assertThrows(CommitException::class.java) { a.commit(first) { fail<Unit>("ran stale block") } }
            }
            val next = a.poll(ZERO)
            assertEquals(3, next.size)
            consumer().use { b ->
                assertThrows(CommitException::class.java) {
                    a.commit(next) {
                        it.insert()
                        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                        assertEquals(3, b.poll(ZERO).size)
                    }
                }
            }
            assertEquals(0, count())
            assertEquals(0L, position())
            assertEquals(3, a.poll(ZERO).size)
        }
    }

    private fun checkDeletion(deletion: String) {
        val remaining = if (deletion == "delete_group('workers')") emptyList() else subscription - topic
        assertEquals(remaining.flatMap { t -> List(t.config.partitions) { t.id.toString() } },
            db.query("SELECT topic_id FROM jpgmq.assignments ORDER BY topic_id"))
    }

    @ParameterizedTest @ValueSource(strings = ["delete_group('workers')", "delete_group('workers','events')", "delete_topic('events')"])
    fun `deletion during seek after lease expiry rolls back the effect`(deletion: String) {
        consumer().use { c ->
            c.commit(c.poll(ZERO))
            val error = assertThrows(SQLException::class.java) {
                c.seekToBeginning(TopicPartition(topic, 0)) { connection ->
                    connection.insert()
                    assertEquals("55006", assertThrows(SQLException::class.java) { db.execute("SELECT jpgmq.$deletion") }.sqlState)
                    db.execute("UPDATE jpgmq.members SET lease_until='-infinity'; SELECT jpgmq.$deletion")
                }
            }
            if (deletion.startsWith("delete_topic") && !topic.compacted) assertEquals("42P01", error.sqlState)
            else assertEquals(WriteOutcome.NOT_COMMITTED, assertInstanceOf(CommitException::class.java, error).outcome)
            assertEquals(0, count())
            checkDeletion(deletion)
            if (deletion.startsWith("delete_group")) assertEquals(0L, c.poll(ZERO).first().offset)
        }
    }

    @ParameterizedTest @ValueSource(strings = ["delete_group('workers')", "delete_group('workers','events')"])
    fun `a lost commit reply leaves the outcome unknown if deletion erased the position`(deletion: String) {
        val fault = CommitFault(source) {
            assertEquals(1, count())
            assertEquals(2L, position())
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'; SELECT jpgmq.$deletion")
        }
        consumer(fault).use { c ->
            val batch = c.poll(ZERO)
            fault.commit = true
            val error = assertThrows(CommitException::class.java) { c.commit(batch) { it.insert() } }
            assertEquals(WriteOutcome.UNKNOWN, error.outcome)
            assertEquals(1, count())
            checkDeletion(deletion)
            assertEquals(0L, c.poll(ZERO).first().offset)
        }
    }

    @Test fun `a lost COMMIT reply never repeats the block for either real outcome`() {
        for (store in listOf(false, true)) {
            val fault = CommitFault(source)
            consumer(fault, "effects-$store").use { c ->
                val a = c.poll(ZERO)
                fault.commit = store
                var calls = 0
                val result = runCatching { c.commit(a) { calls++; it.insert() } }
                assertEquals(1, calls)
                if (store) {
                    result.getOrThrow()
                    assertEquals(1, count())
                    assertTrue(c.poll(ZERO).isEmpty())
                } else {
                    val error = assertInstanceOf(CommitException::class.java, result.exceptionOrNull())
                    assertEquals(WriteOutcome.NOT_COMMITTED, error.outcome)
                    assertEquals(0, count())
                    assertEquals(2, c.poll(ZERO).size)
                }
            }
        }
    }
}

internal class CommitFault(private val source: DataSource, private val afterCommit: () -> Unit = {}) : DataSource by source {
    var commit: Boolean? = null
    override fun getConnection(): Connection {
        val c = source.connection
        return object : Connection by c {
            override fun commit() {
                val store = this@CommitFault.commit ?: return c.commit()
                this@CommitFault.commit = null
                if (store) {
                    c.commit()
                    afterCommit()
                } else c.rollback()
                c.close()
                throw SQLException("Connection lost during commit", "08006")
            }
        }
    }
}
