package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.postgresql.PGConnection
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class EnvironmentTest : StorageFixture() {
    @Test fun `the documented role can open and use existing and future topics without DDL`() {
        val role = db.name + "_app"
        val guide = java.nio.file.Files.readString(java.nio.file.Path.of("docs/production.md"))
        val grants = guide.substringAfter("```sql").substringBefore("```").replace("jpgmq_app", role)
        db.execute("REVOKE EXECUTE ON ALL FUNCTIONS IN SCHEMA jpgmq FROM PUBLIC")
        db.executeAsAdmin("CREATE ROLE $role; GRANT $role TO ${db.name}")
        try {
            val app = object : DataSource by source {
                override fun getConnection(): Connection = source.connection.also { c ->
                    c.createStatement().use { it.execute("SET ROLE $role") }
                }
            }
            for (name in listOf("events", "later")) {
                if (name == "later") create(TopicConfig(name, 1) { segments = 5 })
                db.execute(grants)
                topic = app.connection.use { c ->
                    assertThrows(java.sql.SQLException::class.java) {
                        c.createStatement().use { it.execute("CREATE TABLE jpgmq.forbidden(id int)") }
                    }
                    assertThrows(java.sql.SQLException::class.java) {
                        c.createStatement().use { it.execute("UPDATE jpgmq.topics SET partitions=1 WHERE false") }
                    }
                    Jpgmq.openTopic(c, name)
                }
                Publisher(app).use { p ->
                    p.publish(List(topic.config.partitions) { PublishRecord(topic, null, partition = it) })
                }
                consumer(app, name).use { c ->
                    c.commit(c.poll(ZERO)) { it.createStatement().use { s -> s.execute("SELECT 1") } }
                    c.seekToEnd(0)
                }
                due()
                repeat(3) { assertEquals(topic.id, maintain(app)) }
                expire(0)
                assertEquals(topic.id, maintain(app))
                assertEquals("1", scalar("SELECT first_segment FROM jpgmq.topics WHERE id=${topic.id}"))
            }
        } finally {
            db.executeAsAdmin("DROP OWNED BY $role; DROP ROLE $role")
        }
    }

    @Test fun `a failed restore cannot replace the original database outcome`() {
        val rejection = java.sql.SQLException("rejected", "23514")
        val raw = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet = throw rejection
        }
        val broken = object : DataSource by raw {
            override fun getConnection(): Connection {
                val c = raw.connection
                c.autoCommit = false
                return object : Connection by c {
                    override fun setAutoCommit(value: Boolean) {
                        if (!value) throw java.sql.SQLException("recycle failed")
                        c.autoCommit = true
                    }
                }
            }
        }
        Publisher(broken).use { p ->
            val e = assertThrows(PublicationException::class.java) { p.publish(PublishRecord(topic, null)) }
            assertEquals(PublicationOutcome.NOT_COMMITTED, e.outcome)
            assertSame(rejection, e.cause)
            assertEquals("recycle failed", e.suppressed.single().message)
        }
    }

    @Test fun `one connection restores settings on success and failure and never limits caller work`() {
        val timeout = Duration.ofMillis(1234)
        oneSlot(source) { isAutoCommit = false }.use { pool ->
            val settings = ConcurrentLinkedQueue<Pair<Boolean, Int>>()
            val probe = object : Intercept(pool) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    assertEquals(1234, connection.networkTimeout)
                    return statement.executeQuery()
                }
                override fun release(connection: Connection) {
                    settings.add(connection.autoCommit to connection.networkTimeout)
                    connection.close()
                }
            }
            val original = pool.connection.use { it.networkTimeout }
            Publisher(probe, PublisherConfig { requestTimeout = timeout }).use { p ->
                val item = PublishRecord(topic, null, partition = 0)
                p.publish(item)
                p.send(item).get(4, SECONDS)
                pool.connection.use {
                    p.publish(it, listOf(item))
                    assertEquals(original, it.networkTimeout)
                    assertFalse(it.autoCommit)
                    it.rollback()
                }
            }
            val config = ConsumerConfig("pool") {
                autoOffsetReset = AutoOffsetReset.EARLIEST
                requestTimeout = timeout
                maxPollRecords = 1
            }
            Consumer(probe, config).use { c ->
                c.subscribe(topic)
                val batch = c.poll(ZERO)
                assertThrows(IllegalStateException::class.java) {
                    c.commit(batch) {
                        assertEquals(original, it.networkTimeout)
                        error("rollback")
                    }
                }
                c.commit(c.poll(ZERO)) { assertEquals(original, it.networkTimeout) }
                c.poll(ZERO)
                c.commit()
                c.seekToBeginning(0)
            }
            maintain(probe, requestTimeout = timeout)
            assertTrue(settings.size >= 10)
            assertEquals(setOf(false to original), settings.toSet())
        }
    }

    @Test fun `network timeout breaks a silent wait without claiming rollback`() {
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM jpgmq.heads FOR UPDATE") }
            try {
                Publisher(source, PublisherConfig { requestTimeout = Duration.ofMillis(250) }).use { p ->
                    val receipt = p.send(PublishRecord(topic, null))
                    val failure = assertThrows(java.util.concurrent.ExecutionException::class.java) { receipt.get(5, SECONDS) }
                    assertEquals(PublicationOutcome.UNKNOWN, (failure.cause as PublicationException).outcome)
                }
            } finally { gate.rollback() }
        }
    }

    @Test fun `transactions and statements use different real PostgreSQL sessions`() {
        val sessions = mutableSetOf<Int>()
        // PGSimpleDataSource opens a fresh session on each checkout. Assert that
        // no autocommit loan spans two statements, or transaction loan two commits.
        val changing = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                sessions.add(raw.unwrap(PGConnection::class.java).backendPID)
                return object : Connection by raw {
                    private var used = false
                    private fun claim() {
                        check(!used)
                        used = true
                    }
                    override fun prepareStatement(sql: String): PreparedStatement {
                        if (raw.autoCommit) claim()
                        return raw.prepareStatement(sql)
                    }
                    override fun createStatement(): java.sql.Statement {
                        if (raw.autoCommit) claim()
                        return raw.createStatement()
                    }
                    override fun commit() { claim(); raw.commit() }
                }
            }
        }
        Publisher(changing).use { it.publish(PublishRecord(topic, null, partition = 0)) }
        consumer(changing).use { c ->
            c.commit(c.poll(ZERO)) { it.createStatement().use { s -> s.execute("SELECT 1") } }
            c.seekToBeginning(0)
            assertEquals(0L, c.poll(ZERO).single().offset)
            c.commit()
        }
        maintain(changing)
        assertTrue(sessions.size >= 9)
    }
}
