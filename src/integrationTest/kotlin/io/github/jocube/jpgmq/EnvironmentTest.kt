package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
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
            for (name in listOf("events", "later", "state")) {
                if (name == "later") create(TopicConfig(name, 1) { segments = 5 })
                if (name == "state") create(TopicConfig(name, 1) {
                    cleanupPolicy = CleanupPolicy.COMPACT_DELETE
                    deleteRetention = Duration.ZERO
                })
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
                if (name == "state") {
                    Publisher(app).use { p ->
                        p.publish(listOf(PublishRecord(topic, null, byteArrayOf()), PublishRecord(topic, byteArrayOf(), "a".toByteArray())))
                    }
                    due()
                    repeat(6) { assertEquals(topic.id, maintain(app)) }
                    assertEquals("", scalar("SELECT coalesce(last_error,'') FROM jpgmq.topics WHERE name='state'"))
                    app.connection.use { c ->
                        c.createStatement().use { s ->
                            for (table in listOf("compaction WHERE forgotten_to=1 AND live_keys=1 AND pending=0",
                                "messages_state", "latest_value('state','a')", "messages_for_key('state','a'::bytea)")) {
                                s.executeQuery("SELECT count(*) FROM jpgmq.$table").use { r -> r.next(); assertEquals(1, r.getInt(1)) }
                            }
                        }
                    }
                    consumer(app, name).use { reader ->
                        reader.poll(ZERO)
                        reader.seekToBeginning(TopicPartition(topic, 0)) { it.createStatement().use { s -> s.execute("SELECT 1") } }
                        reader.commit(reader.poll(ZERO))
                        assertTrue(reader.isCaughtUp())
                        // A missing tail requires ACCESS SHARE on the whole log.
                        db.execute("UPDATE jpgmq.heads SET next_offset=next_offset+1 WHERE topic_id=${topic.id}")
                        val error = assertThrows(java.sql.SQLException::class.java) { reader.poll(ZERO) }
                        assertTrue("missing log offset" in error.message!!, error.message)
                    }
                    continue
                }
                Publisher(app).use { p ->
                    p.publish(List(topic.config.partitions) { PublishRecord(topic, null, partition = it) })
                }
                consumer(app, name).use { c ->
                    c.commit(c.poll(ZERO)) { it.createStatement().use { s -> s.execute("SELECT 1") } }
                    val all = c.assignment()
                    val ends = c.endOffsets(all)
                    assertEquals(all.associateWith { 1L }, ends)
                    c.seekToBeginning(all)
                    assertEquals(c.beginningOffsets(all), all.associateWith(c::committed))
                    c.seekToEnd(all)
                    assertEquals(ends, all.associateWith(c::position))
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

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `one connection restores settings on success and failure and never limits caller work`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        val timeout = Duration.ofMillis(1234)
        oneSlot(source) { isAutoCommit = false }.use { pool ->
            val settings = ConcurrentLinkedQueue<Pair<Boolean, Int>>()
            val probe = object : Intercept(pool) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    assertEquals(0, statement.queryTimeout)
                    assertTrue(connection.networkTimeout > 2234)
                    return statement.executeQuery()
                }
                override fun release(connection: Connection) {
                    settings.add(connection.autoCommit to connection.networkTimeout)
                    connection.close()
                }
            }
            val original = pool.connection.use { it.networkTimeout }
            Publisher(probe, PublisherConfig { requestTimeout = timeout }).use { p ->
                val item = PublishRecord(topic, null, keyFor(0), partition = if (topic.compacted) null else 0)
                p.publish(item)
                p.send(item).get(4, SECONDS)
                pool.connection.use {
                    p.publish(it, listOf(item))
                    assertEquals(original, it.networkTimeout)
                    it.createStatement().use { s -> assertEquals(0, s.queryTimeout) }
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
                c.commit(c.poll(ZERO)) {
                    assertEquals(original, it.networkTimeout)
                    it.createStatement().use { s -> assertEquals(0, s.queryTimeout) }
                }
                c.poll(ZERO)
                c.commit()
                c.seekToBeginning(TopicPartition(topic, 0))
            }
            maintain(probe, requestTimeout = timeout)
            assertTrue(settings.size >= 10)
            assertEquals(setOf(false to original), settings.toSet())
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `transactions and statements use different real PostgreSQL sessions`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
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
        Publisher(changing).use { it.publish(PublishRecord(topic, null, keyFor(0), partition = if (topic.compacted) null else 0)) }
        consumer(changing).use { c ->
            c.commit(c.poll(ZERO)) { it.createStatement().use { s -> s.execute("SELECT 1") } }
            c.seekToBeginning(TopicPartition(topic, 0))
            assertEquals(0L, c.poll(ZERO).single().offset)
            c.commit()
        }
        maintain(changing)
        assertTrue(sessions.size >= if (topic.compacted) 8 else 9)
    }
}
