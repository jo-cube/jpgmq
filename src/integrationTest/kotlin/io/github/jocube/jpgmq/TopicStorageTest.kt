package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class TopicStorageTest : StorageFixture() {
    @Test fun `definitions persist and conflicts never change heads`() {
        val c = topic.config
        db.execute("UPDATE jpgmq.heads SET next_offset=9 WHERE partition_id=1")
        assertEquals(topic, create(c))
        for (other in listOf(
            c.copy(partitions = 2), c.copy(retention = Duration.ofMillis(1)), c.copy(keyLookup = false),
            c.copy(partitioner = Partitioner.MURMUR3), c.copy(compression = Compression.OFF),
        )) assertThrows(IllegalArgumentException::class.java) { create(other) }
        assertEquals(listOf("0", "9", "0", "0"), db.query("SELECT next_offset FROM jpgmq.heads ORDER BY partition_id"))
        assertThrows(SQLException::class.java) { db.execute("UPDATE jpgmq.heads SET next_offset=-1") }
        source.connection.use { assertThrows(IllegalArgumentException::class.java) { Jpgmq.createTopic(it, c) } }
    }

    @Test fun `ring logged owned and rolled back together`() {
        val log = "jpgmq.log_${topic.id}"
        assertEquals("5", scalar("""
            SELECT count(*) FROM pg_partition_tree('$log') t JOIN pg_class c ON c.oid=t.relid
            WHERE relpersistence='p' AND pg_get_userbyid(relowner)=current_user
        """))
        assertEquals("l", scalar("SELECT attcompression FROM pg_attribute WHERE attrelid='${log}_0'::regclass AND attname='vals'"))
        source.connection.use {
            it.autoCommit = false
            val temp = Jpgmq.createTopic(it, TopicConfig("temporary", 2, compression = Compression.OFF))
            it.rollback()
            assertEquals("t", scalar("SELECT to_regclass('jpgmq.log_${temp.id}') IS NULL"))
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.heads WHERE topic_id=${temp.id}"))
        }
    }

    @Test fun `creators see commit conflict or rollback`() {
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            repeat(3) { index ->
                val config = TopicConfig("concurrent-$index", 1)
                val next = if (index == 0) config else config.copy(partitions = 2)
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
}
