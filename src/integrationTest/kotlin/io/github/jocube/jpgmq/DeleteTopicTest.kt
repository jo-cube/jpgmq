package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import java.sql.SQLException
import java.time.Duration.ZERO
import java.time.Instant
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class DeleteTopicTest : StorageFixture() {
    private val remove get() = "SELECT jpgmq.delete_topic('${topic.config.name}')"

    @Test fun `only the actual schema owner with fresh snapshots may delete`() {
        assertEquals("42501", assertThrows(SQLException::class.java) { db.executeAsAdmin(remove) }.sqlState)
        val error = assertThrows(SQLException::class.java) { db.execute("BEGIN ISOLATION LEVEL REPEATABLE READ; $remove") }
        assertTrue("READ COMMITTED" in error.message!!)
        assertEquals("42704", assertThrows(SQLException::class.java) { db.execute("SELECT jpgmq.delete_topic('absent')") }.sqlState)
    }

    @Test fun `a compacted reader holding latest can still open the log`() {
        topic = create(TopicConfig("state", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        source.transaction { c ->
            c.createStatement().use { s ->
                s.execute("SELECT FROM jpgmq.latest_${topic.id}")
                assertEquals("55P03", assertThrows(SQLException::class.java) { db.execute(remove) }.sqlState)
                s.execute("SELECT FROM jpgmq.log_${topic.id}")
            }
        }
        db.execute(remove)
    }

    @ParameterizedTest @EnumSource(CleanupPolicy::class)
    fun `deletion rolls back as a unit and old handles cannot reach a replacement`(policy: CleanupPolicy) {
        val other = topic
        val name = if (policy == CleanupPolicy.DELETE) "Case.Sensitive" else "x".repeat(249)
        topic = create(TopicConfig(name, 1) { cleanupPolicy = policy })
        val id = topic.id
        publish()
        rotate()
        val view = if (name.length <= 54) "messages_$name" else "messages_" + name.take(53 - id.toString().length) + "$" + id
        val read = "SELECT count(*) FROM jpgmq.\"$view\""
        consumer().use { it.commit(it.poll(ZERO)) }
        source.connection.use { c ->
            c.autoCommit = false
            c.createStatement().use { it.execute(remove) }
            c.rollback()
        }
        assertEquals("1", scalar(read))
        assertEquals("1", scalar("SELECT position FROM jpgmq.assignments"))
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { p ->
            db.execute(remove)
            for (table in listOf("assignments", "heads", "segments", "floors")) {
                assertEquals("0", scalar("SELECT count(*) FROM jpgmq.$table WHERE topic_id=$id"), table)
            }
            assertEquals("0", scalar("""
                SELECT count(*) FROM pg_class WHERE relnamespace='jpgmq'::regnamespace
                AND (relname='$view' OR relname='latest_$id' OR relname ~ '^log_${id}(_|$)')
            """))
            val fresh = create(topic.config)
            assertNotEquals(id, fresh.id)
            val old = assertThrows(PublicationException::class.java) { p.publish(PublishRecord(topic, byteArrayOf(), null)) }
            assertEquals(WriteOutcome.NOT_COMMITTED, old.outcome)
            assertTrue("deleted" in old.message!!)
            assertEquals(0L, p.publish(PublishRecord(fresh, byteArrayOf(), null)).offset)
            assertEquals(0L, p.publish(PublishRecord(other, null)).offset)
        }
    }

    @ParameterizedTest @ValueSource(strings = ["beginning", "end", "time"])
    fun `an old partition cannot get offsets from a replacement`(lookup: String) {
        val old = TopicPartition(topic, 0)
        db.execute(remove)
        topic = create(topic.config)
        publish()
        val fresh = TopicPartition(topic, 0)
        Consumer(source, ConsumerConfig("offsets") { automaticCleanup = false }).use { c ->
            val error = assertThrows(SQLException::class.java) {
                when (lookup) {
                    "beginning" -> c.beginningOffsets(listOf(old))
                    "end" -> c.endOffsets(listOf(old))
                    else -> c.offsetsForTimes(mapOf(old to Instant.EPOCH))
                }
            }
            if (lookup == "time") {
                assertTrue("Topic 'events' was deleted and created again. Open it again." in error.message!!, error.message)
                assertThrows(SQLException::class.java) {
                    c.offsetsForTimes(mapOf(old to Instant.EPOCH, fresh to Instant.MAX))
                }
            }
            assertEquals(0L, c.beginningOffsets(listOf(fresh))[fresh])
            assertEquals(1L, c.endOffsets(listOf(fresh))[fresh])
            assertEquals(0L, c.offsetsForTimes(mapOf(fresh to Instant.EPOCH))[fresh]?.offset)
        }
    }

    @Test fun `a reader pins the view while a new subscription wins the race`() {
        publish()
        due()
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            consumer(start = AutoOffsetReset.LATEST).use { reader ->
                val deletion = source.transaction { c ->
                    c.createStatement().use { it.execute("SELECT * FROM jpgmq.messages_events") }
                    val result = tasks.submit<String> { assertThrows(SQLException::class.java) { db.execute(remove) }.sqlState }
                    waitForBlocker(c)
                    assertNull(maintain(source))
                    assertNull(cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 250, true).id)
                    assertTrue(reader.poll(ZERO).isEmpty())
                    result
                }
                assertEquals("55006", deletion.get(5, SECONDS))
                assertEquals("55006", assertThrows(SQLException::class.java) { db.execute(remove) }.sqlState)
                publish()
                assertEquals(1L, reader.poll(ZERO).single().offset)
            }
        }
    }

    @Test fun `a deletion ahead of a latest join leaves no member or position`() {
        val group = Membership(source, ConsumerConfig("late"), subscription)
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val joining = source.transaction { c ->
                c.createStatement().use { it.execute(remove) }
                val result = tasks.submit<String> { assertThrows(SQLException::class.java) { group.join() }.sqlState }
                waitForBlocker(c)
                result
            }
            assertEquals("42704", joining.get(5, SECONDS))
        }
        for (table in listOf("groups", "members", "assignments")) assertEquals("0", scalar("SELECT count(*) FROM jpgmq.$table"))
    }

    @Test fun `an expired reader loses the subscription but keeps its other saved position`() {
        val other = create(TopicConfig("other", 1))
        Publisher(source).use { it.publish(PublishRecord(other, null)) }
        Consumer(source, ConsumerConfig("multi") { automaticCleanup = false }).use { c ->
            c.subscribe(listOf(topic, other))
            c.poll(ZERO)
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            db.execute(remove)
            val failure = assertThrows(SQLException::class.java) { c.poll(ZERO) }
            assertTrue("deleted" in failure.message!!)
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
            assertEquals(listOf("${other.id}:1"), db.query("SELECT topic_id||':'||position FROM jpgmq.assignments"))
        }
    }

    @ParameterizedTest @EnumSource(CleanupPolicy::class)
    fun `deletion waits for cleanup and subsequent passes find nothing`(policy: CleanupPolicy) {
        topic = create(TopicConfig("busy", 1) { cleanupPolicy = policy })
        publish()
        due()
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val deletion = source.transaction { c ->
                c.createStatement().use { s ->
                    s.executeQuery(MANUAL_PASS).use { r -> r.next(); assertEquals(topic.id, decodePass(r.getArray(1)).id) }
                }
                tasks.submit { db.execute(remove) }.also { waitForBlocker(c) }
            }
            deletion.get(5, SECONDS)
        }
        assertNull(maintain(source))
        assertTrue(cleanupReport(source, DEFAULT_REQUEST_TIMEOUT).isEmpty())
    }

    @Test fun `the log drains before heads and later shared publishes and sends fail`() {
        val record = PublishRecord(topic, null, byteArrayOf(1), partition = 0)
        Publisher(source, PublisherConfig { automaticCleanup = false; maxInFlightPerPartition = 1 }).use { p ->
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                source.connection.use { c ->
                    c.autoCommit = false
                    p.publish(c, listOf(record))
                    val ahead = pendingPublish { p.publish(record) }
                    waitForBlocker(c)
                    val timeout = assertThrows(SQLException::class.java) { db.execute("SET lock_timeout='50ms'; $remove") }
                    assertEquals("55P03", timeout.sqlState)
                    val deletion = tasks.submit { db.execute(remove) }
                    val waiting = "FROM pg_locks WHERE database=(SELECT oid FROM pg_database WHERE datname=current_database()) " +
                        "AND relation='jpgmq.log_${topic.id}'::regclass AND NOT granted"
                    eventually { db.query("SELECT mode $waiting") == listOf("AccessExclusiveLock") }
                    val behind = List(2) { pendingPublish { p.publish(record) } } + p.send(record)
                    eventually { scalar("SELECT count(*) $waiting") == "2" }
                    c.commit()
                    assertEquals(1L, ahead.get(5, SECONDS).single().offset)
                    deletion.get(5, SECONDS)
                    for (call in behind) {
                        val error = assertThrows(ExecutionException::class.java) { call.get(5, SECONDS) }
                        val failure = assertInstanceOf(PublicationException::class.java, error.cause)
                        assertEquals(WriteOutcome.NOT_COMMITTED, failure.outcome)
                    }
                }
            }
        }
    }
}
