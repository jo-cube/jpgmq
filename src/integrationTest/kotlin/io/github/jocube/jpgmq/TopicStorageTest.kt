package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class TopicStorageTest : StorageFixture() {
    @Test fun `the catalog refuses plain deletion and changes to identity routing and storage`() {
        val plain = assertThrows(SQLException::class.java) { db.execute("DELETE FROM jpgmq.topics") }
        assertTrue("jpgmq.delete_topic" in plain.message!!)
        for (change in listOf(
            "id=DEFAULT", "name='Events'", "partitions=5", "partitioner='MURMUR3'", "slots=9",
            "compression='OFF'", "key_lookup=false", "cleanup_policy='COMPACT'", "cleanup_policy='COMPACT_DELETE'",
        )) {
            val error = assertThrows(SQLException::class.java, { db.execute("UPDATE jpgmq.topics SET $change") }, change)
            assertTrue("fixed at creation" in error.message!!, error.message)
        }
        val state = create(TopicConfig("state", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        assertThrows(SQLException::class.java) { db.execute("UPDATE jpgmq.topics SET cleanup_policy='DELETE' WHERE id=${state.id}") }
        db.execute("UPDATE jpgmq.topics SET name=name, partitions=partitions, cleanup_policy=cleanup_policy")
        assertEquals(topic.config, Jpgmq.openTopic(source, "events").config)
    }

    @Test fun `changing settings preserves the topic and its assignments`() {
        val before = topic
        consumer().use { reader ->
            reader.poll(Duration.ZERO)
            val guide = java.nio.file.Files.readString(java.nio.file.Path.of("docs/production.md"))
            db.execute(guide.substringAfter("### Changing topic settings").substringAfter("```sql").substringBefore("```"))
            val after = Jpgmq.openTopic(source, before.config.name)
            assertEquals(Duration.ofDays(2), after.config.retention)
            assertEquals(before, after)
            assertEquals(before.hashCode(), after.hashCode())
            assertEquals(0L, reader.position(TopicPartition(after, 0)))
            assertThrows(IllegalArgumentException::class.java) { create(before.config) }
        }
    }

    @Test fun `the row check allows a larger batch after a single settings update`() {
        db.execute("UPDATE jpgmq.topics SET max_message_bytes=2097152 WHERE id=${topic.id}")
        val larger = Jpgmq.openTopic(source, topic.config.name)
        val value = ByteArray(4096)
        Publisher(source).use { writer ->
            val records = List(500) { PublishRecord(larger, null, value, partition = 0) }
            assertEquals(500, writer.publish(records).size)
            assertTrue(scalar("SELECT max(bytes) FROM jpgmq.log_${topic.id}").toInt() > MIB)
            val error = assertThrows(SQLException::class.java) { db.execute("UPDATE jpgmq.log_${topic.id} SET bytes=4194305") }
            assertEquals("23514", error.sqlState)
            db.execute("UPDATE jpgmq.topics SET max_message_bytes=1024 WHERE id=${topic.id}")
            val smaller = Jpgmq.openTopic(source, topic.config.name)
            assertThrows(PublicationException::class.java) { writer.publish(PublishRecord(smaller, value)) }
            writer.publish(records.first())
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `topic operations own the loan with either pool default`(auto: Boolean) {
        oneSlot(source) { isAutoCommit = auto }.use { pool ->
            val config = TopicConfig("pooled", 2)
            val stored = Jpgmq.createTopic(pool, config)
            source.connection.use { assertEquals(stored, Jpgmq.openTopic(it, config.name)) }
            assertThrows(IllegalArgumentException::class.java) { Jpgmq.createTopic(pool, TopicConfig(config.name, 3)) }
            assertThrows(IllegalStateException::class.java) { Jpgmq.openTopic(pool, "missing") }
            assertEquals(stored, Jpgmq.openTopic(pool, config.name))
            pool.connection.use { assertEquals(auto, it.autoCommit) }
        }
    }

    @Test fun `topic operations validate request timeouts before checkout`() {
        assertThrows(IllegalArgumentException::class.java) { Jpgmq.createTopic(source, topic.config, Duration.ZERO) }
        assertThrows(IllegalArgumentException::class.java) { Jpgmq.openTopic(source, topic.config.name, Duration.ZERO) }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `nonstandard rings and larger messages survive reopen and fetch`(cleanup: CleanupPolicy) {
        val config = TopicConfig("custom", 1) {
            cleanupPolicy = cleanup
            segments = 5
            maxMessageBytes = 4 * MIB
        }
        topic = create(config)
        assertEquals(topic, create(config))
        assertEquals(5, topic.slots)
        assertThrows(IllegalArgumentException::class.java) { create(TopicConfig("custom", 1) { segments = 5 }) }
        assertThrows(IllegalArgumentException::class.java) { create(TopicConfig("custom", 1) { maxMessageBytes = 4 * MIB }) }
        val value = ByteArray(4 * MIB) { it.toByte() }
        Publisher(source).use { p ->
            p.publish(PublishRecord(topic, if (topic.compacted) byteArrayOf() else null, value))
            assertThrows(PublicationException::class.java) { p.send(PublishRecord(topic, byteArrayOf(1), value)) }
        }
        Consumer(source, ConsumerConfig("custom") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            fetchMaxBytes = 1
        }).use { c ->
            c.subscribe(topic)
            assertArrayEquals(value, c.poll(Duration.ZERO).single().value)
        }
    }

    @Test fun `definitions persist and conflicts never change heads`() {
        val c = topic.config
        db.execute("UPDATE jpgmq.heads SET next_offset=9 WHERE partition_id=1")
        assertEquals(topic, create(c))
        val conflict = assertThrows(IllegalArgumentException::class.java) {
            create(TopicConfig(c.name, 2) { keyLookup = false })
        }
        assertEquals("Topic events already exists with partitions=4 (requested 2), keyLookup=true (requested false).", conflict.message)
        for (other in listOf(
            TopicConfig(c.name, 2),
            TopicConfig(c.name, c.partitions) { retention = Duration.ofMillis(1) },
            TopicConfig(c.name, c.partitions) { keyLookup = false },
            TopicConfig(c.name, c.partitions) { partitioner = Partitioner.MURMUR3 },
            TopicConfig(c.name, c.partitions) { compression = Compression.OFF },
        )) assertThrows(IllegalArgumentException::class.java) { create(other) }
        assertEquals(listOf("0", "9", "0", "0"), db.query("SELECT next_offset FROM jpgmq.heads ORDER BY partition_id"))
        assertThrows(SQLException::class.java) { db.execute("UPDATE jpgmq.heads SET next_offset=-1") }
    }

    @Test fun `simultaneous auto-commit creators return one complete topic and reusable connections`() {
        val start = CyclicBarrier(12)
        val config = TopicConfig("shared", 3)
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val calls = List(start.parties) {
                tasks.submit<Topic> {
                    source.connection.use { c ->
                        start.await(8, SECONDS)
                        val created = Jpgmq.createTopic(c, config)
                        assertTrue(c.autoCommit)
                        assertEquals(created, Jpgmq.openTopic(c, config.name))
                        created
                    }
                }
            }
            val created = calls.map { it.get(10, SECONDS) }.distinct().single()
            assertEquals("3", scalar("SELECT count(*) FROM jpgmq.heads WHERE topic_id=${created.id}"))
        }
    }

    @Test fun `auto-commit rolls back partial DDL and leaves the connection usable after a conflict`() {
        db.execute("CREATE VIEW jpgmq.messages_broken AS SELECT 1")
        source.connection.use { c ->
            val config = TopicConfig("broken", 2)
            assertEquals("42P07", assertThrows(SQLException::class.java) { Jpgmq.createTopic(c, config) }.sqlState)
            assertTrue(c.autoCommit)
            assertThrows(IllegalStateException::class.java) { Jpgmq.openTopic(c, config.name) }
            assertEquals("1", scalar("SELECT count(*) FROM pg_class WHERE relnamespace='jpgmq'::regnamespace AND relkind='p'"))
            db.execute("DROP VIEW jpgmq.messages_broken")
            val created = Jpgmq.createTopic(c, config)
            assertThrows(IllegalArgumentException::class.java) { Jpgmq.createTopic(c, TopicConfig(config.name, 1)) }
            assertTrue(c.autoCommit)
            assertEquals(created, Jpgmq.openTopic(c, config.name))
        }
    }

    @Test fun `ring logged owned and rolled back together`() {
        val log = "jpgmq.log_${topic.id}"
        assertEquals(8, topic.slots)
        assertEquals("9", scalar("""
            SELECT count(*) FROM pg_partition_tree('$log') t JOIN pg_class c ON c.oid=t.relid
            WHERE relpersistence='p' AND pg_get_userbyid(relowner)=current_user
        """))
        assertEquals("l", scalar("SELECT attcompression FROM pg_attribute WHERE attrelid='${log}_0'::regclass AND attname='vals'"))
        source.connection.use {
            it.autoCommit = false
            val temp = Jpgmq.createTopic(it, TopicConfig("temporary", 2) { compression = Compression.OFF })
            assertFalse(it.autoCommit)
            it.rollback()
            assertEquals("t", scalar("SELECT to_regclass('jpgmq.log_${temp.id}') IS NULL"))
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.heads WHERE topic_id=${temp.id}"))
        }
    }

    @Test fun `creators see commit conflict or rollback`() {
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            repeat(3) { index ->
                val config = TopicConfig("concurrent-$index", 1)
                val next = if (index == 0) config else TopicConfig(config.name, 2)
                source.connection.use {
                    it.autoCommit = false
                    val first = Jpgmq.createTopic(it, config)
                    val second = tasks.submit<Result<Topic>> { runCatching { create(next) } }
                    try { waitForBlocker(it) } finally { if (index == 2) it.rollback() else it.commit() }
                    val result = second.get(8, SECONDS)
                    when (index) {
                        0 -> assertEquals(first, result.getOrThrow())
                        1 -> assertInstanceOf(IllegalArgumentException::class.java, result.exceptionOrNull())
                        else -> assertEquals(next, result.getOrThrow().config)
                    }
                }
            }
        }
    }

    @Test fun `fixed width log fields are packed before arrays`() {
        assertEquals(listOf("base_offset", "last_offset", "appended_at", "partition_id", "bytes", "slot"),
            db.query("SELECT attname FROM pg_attribute WHERE attrelid='jpgmq.log_${topic.id}_0'::regclass AND attnum BETWEEN 1 AND 6 ORDER BY attnum"))
    }

    @Test fun `missing lz4 explains how to create an uncompressed topic`() {
        source.connection.use { c ->
            c.autoCommit = false
            val fault = object : java.sql.Connection by c {
                override fun createStatement(): java.sql.Statement {
                    val ddl = c.createStatement()
                    return object : java.sql.Statement by ddl {
                        override fun execute(sql: String): Boolean {
                            if ("COMPRESSION lz4" in sql) throw SQLException("compression method lz4 not supported", "0A000")
                            return ddl.execute(sql)
                        }
                    }
                }
            }
            val config = TopicConfig("plain", 1)
            val e = assertThrows(SQLException::class.java) { Jpgmq.createTopic(fault, config) }
            assertEquals("0A000", e.sqlState)
            assertTrue("Compression.OFF" in e.message!!, e.message)
            c.rollback()
            Jpgmq.createTopic(fault, TopicConfig(config.name, 1) { compression = Compression.OFF })
            c.commit()
        }
    }
}
