package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import org.postgresql.PGConnection
import org.postgresql.ds.PGSimpleDataSource
import org.postgresql.jdbc.PgConnection
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.ConcurrentLinkedQueue
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class EnvironmentTest : StorageFixture() {
    @ParameterizedTest
    @CsvSource("prepareThreshold,-1", "prepareThreshold,0", "preferQueryMode,simple", "defaultRowFetchSize,1", "autosave,always")
    fun `driver settings preserve both results for reads and writes`(property: String, value: String) {
        val driver = db.proxied(db.port) as PGSimpleDataSource
        driver.setProperty(property, value)
        val first = TopicPartition(topic, 0)
        oneSlot(driver).use { pool ->
            Publisher(pool, PublisherConfig { automaticCleanup = false }).use { p ->
                p.publish(List(2) { PublishRecord(topic, null, byteArrayOf(1), partition = 0) })
            }
            consumer(pool, limit = 1).use { c ->
                val one = c.poll(ZERO)
                assertEquals(0L, one.single().offset)
                c.commit(one)
                assertEquals(1L, c.committed(first))
                val two = c.poll(ZERO)
                assertEquals(1L, two.single().offset)
                c.commit(two) { assertEquals("1", it.strings("SELECT 1").single()) }
                assertEquals(2L, c.committed(first))
                val all = c.assignment()
                assertEquals(all.associateWith { 0L }, c.beginningOffsets(all))
                c.seekToBeginning(all)
                assertEquals(0L, c.committed(first))
                assertEquals(0L, c.poll(ZERO).single().offset)
            }
            pool.connection.use {
                val pg = it.unwrap(PgConnection::class.java)
                assertEquals(driver.prepareThreshold, pg.prepareThreshold)
                assertEquals(driver.prepareThreshold == -1, pg.forceBinary)
            }
        }
    }

    @Test fun `the documented role can open and use existing and future topics without DDL`() {
        val role = db.name + "_app"
        val guide = java.nio.file.Files.readString(java.nio.file.Path.of("docs/production.md"))
        val grants = guide.substringAfter("### Application role").substringAfter("```sql").substringBefore("```").replace("jpgmq_app", role)
        db.executeAsAdmin("CREATE ROLE $role; GRANT $role TO ${db.name}")
        try {
            val app = object : DataSource by source {
                override fun getConnection(): Connection = source.connection.also { c ->
                    c.createStatement().use { it.execute("SET ROLE $role; SET search_path = pg_temp, public") }
                }
            }
            create(TopicConfig("first", 4))
            db.execute(grants)
            db.execute(guide.substringAfter("### Existing topics").substringAfter("```sql").substringBefore("```")
                .replace("jpgmq_app", role))
            val failure = assertThrows(IllegalStateException::class.java) { Jpgmq.initialize(app) }
            assertTrue("Nothing was changed" in failure.message!! && "owner" in failure.message!!, failure.message)
            assertTrue(failure.cause is org.flywaydb.core.api.FlywayException)
            for (name in listOf("first", "later", "state")) {
                if (name == "later") create(TopicConfig(name, 1) { segments = 5 })
                if (name == "state") create(TopicConfig(name, 1) {
                    cleanupPolicy = CleanupPolicy.COMPACT_DELETE
                    deleteRetention = Duration.ZERO
                })
                topic = app.connection.use { c ->
                    assertThrows(java.sql.SQLException::class.java) {
                        c.createStatement().use { it.execute("CREATE TABLE jpgmq.forbidden(id int)") }
                    }
                    assertThrows(java.sql.SQLException::class.java) {
                        c.createStatement().use { it.execute("UPDATE jpgmq.topics SET partitions=1 WHERE false") }
                    }
                    val error = assertThrows(java.sql.SQLException::class.java) { Jpgmq.createTopic(c, topic.config) }
                    assertTrue("owner" in error.message!!)
                    val opened = Jpgmq.openTopic(c, name)
                    for (sql in listOf("TRUNCATE jpgmq.log_${opened.id}_0", "UPDATE jpgmq.floors SET compacted_to=0") +
                        if (name == "state") listOf("DELETE FROM jpgmq.latest_${opened.id}") else emptyList()) {
                        assertEquals("42501", assertThrows(java.sql.SQLException::class.java, {
                            c.createStatement().use { it.execute(sql) }
                        }, sql).sqlState)
                    }
                    opened
                }
                if (name == "state") {
                    Publisher(app).use { p ->
                        p.publish(listOf(PublishRecord(topic, byteArrayOf(), null), PublishRecord(topic, "a".toByteArray(), byteArrayOf())))
                    }
                    due()
                    repeat(6) { assertEquals(topic.id, maintain(app)) }
                    assertEquals("", scalar("SELECT coalesce(last_error,'') FROM jpgmq.topics WHERE name='state'"))
                    assertEquals("1/1/0", scalar("SELECT forgotten_to||'/'||live_keys||'/'||pending FROM jpgmq.compaction"))
                    consumer(app, name).use { reader ->
                        reader.poll(ZERO)
                        reader.seekToBeginning(TopicPartition(topic, 0)) { it.createStatement().use { s -> s.execute("SELECT 1") } }
                        reader.commit(reader.poll(ZERO))
                        assertTrue(reader.isCaughtUp())
                        val p = TopicPartition(topic, 0)
                        assertEquals(1L, reader.offsetsForTimes(mapOf(p to java.time.Instant.EPOCH))[p]?.offset)
                        // A missing tail requires ACCESS SHARE on the whole log.
                        db.execute("UPDATE jpgmq.heads SET next_offset=next_offset+1 WHERE topic_id=${topic.id}")
                        val error = assertThrows(java.sql.SQLException::class.java) { reader.poll(ZERO) }
                        assertTrue("missing log offset" in error.message!!, error.message)
                    }
                    continue
                }
                Publisher(app).use { p ->
                    p.publish(List(topic.config.partitions) { PublishRecord(topic, null, null, partition = it) })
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

    @Test fun `the documented read only role can use every lookup and view and change nothing`() {
        val role = db.name + "_reader"
        val guide = java.nio.file.Files.readString(java.nio.file.Path.of("docs/production.md"))
        val grants = guide.substringAfter("### A read-only role").substringAfter("```sql").substringBefore("```").replace("jpgmq_reader", role)
        db.executeAsAdmin("CREATE ROLE $role; GRANT $role TO ${db.name}")
        try {
            db.execute(grants)
            db.execute(guide.substringAfter("### Existing topics").substringAfter("```sql").substringBefore("```")
                .replace("SELECT, INSERT", "SELECT").replace("jpgmq_app", role))
            val topics = listOf(topic) + listOf(CleanupPolicy.COMPACT, CleanupPolicy.COMPACT_DELETE).map { policy ->
                create(TopicConfig("a".repeat(50) + policy, 1) { cleanupPolicy = policy })
            }
            for (t in topics) {
                topic = t
                Publisher(source).use { p -> p.publish(List(3) { PublishRecord(t, "a".toByteArray(), null) }) }
                if (t.compacted) {
                    db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
                    rotate()
                    assertEquals(t.id, maintain(source))
                    Publisher(source).use { p -> p.publish(PublishRecord(t, "a".toByteArray(), null)) }
                }
            }
            val internal = setOf("expand_messages", "read_messages", "find_key")
            val calls = listOf("message_at('%s',%p,%n)", "latest_messages('%s',9)", "latest_messages('%s',9,%p)",
                "messages_since('%s','-infinity',9)", "messages_since('%s','-infinity',9,%p)",
                "offsets_for_times('%s','-infinity')", "search_times(jpgmq.find_topic('%s','{0}'),'{0}','{-infinity}')",
                "messages_for_key('%s','a')", "messages_for_key('%s','a'::bytea,%p)", "latest_value('%s','a')", "latest_value('%s','a'::bytea)")
            assertEquals(db.query("SELECT DISTINCT proname FROM pg_proc WHERE proretset AND pronamespace='jpgmq'::regnamespace").toSet(),
                calls.map { it.substringBefore('(') }.toSet() + internal)
            source.connection.use { c ->
                fun count(sql: String) = c.strings("SELECT count(*) FROM jpgmq.$sql").single()!!.toInt()
                val places = topics.map { t -> c.strings("SELECT partition||','||(head-1) FROM jpgmq.partitions WHERE topic_id=${t.id} AND messages>0").single()!!.split(',') }
                c.createStatement().use { it.execute("SET ROLE $role; SET search_path = pg_temp, public") }
                for ((t, place) in topics.zip(places)) for (call in calls) {
                    val sql = call.replace("%s", t.config.name).replace("%p", place[0]).replace("%n", place[1])
                    assertTrue(count(sql) > 0, sql)
                }
                val views = c.strings("SELECT quote_ident(viewname) FROM pg_views WHERE schemaname='jpgmq'")
                assertEquals(8, views.size)
                for (view in views) assertTrue(count(view!!) >= if (view == "consumer_lag") 0 else 1, view)
                for (change in listOf("UPDATE jpgmq.topics SET partitions=1", "DELETE FROM jpgmq.floors", "TRUNCATE jpgmq.log_1",
                    "INSERT INTO jpgmq.groups(name) VALUES ('x')", "UPDATE jpgmq.heads SET next_offset=0")) {
                    assertEquals("42501", assertThrows(java.sql.SQLException::class.java, { c.createStatement().use { it.execute(change) } }, change).sqlState)
                }
                // Inspection never authorizes a maintenance pass.
                db.execute("UPDATE jpgmq.topics SET next_run='-infinity'")
                fun state() = db.query("SELECT t::text FROM jpgmq.topics t UNION ALL SELECT c::text FROM jpgmq.cleanup_clock c ORDER BY 1")
                val before = state()
                assertEquals("42501", assertThrows(java.sql.SQLException::class.java) {
                    c.createStatement().use { it.execute(MANUAL_PASS) }
                }.sqlState)
                assertEquals(before, state())
            }
        } finally { db.executeAsAdmin("DROP OWNED BY $role; DROP ROLE $role") }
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
            assertEquals(WriteOutcome.NOT_COMMITTED, e.outcome)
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
                val item = PublishRecord(topic, keyFor(0), null, partition = if (topic.compacted) null else 0)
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
        Publisher(changing).use { it.publish(PublishRecord(topic, keyFor(0), null, partition = if (topic.compacted) null else 0)) }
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
