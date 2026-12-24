package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.io.File
import java.time.Duration
import javax.sql.DataSource

internal class PriceTableTest : CompactFixture() {
    @Test fun `the guide keeps the table and position together across restarts and deletes`() {
        topic = create(TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        fun queries(guide: String) = File("docs/$guide.md").readText()
            .split("```sql").drop(1).map { it.substringBefore("```") }
        val sql = queries("rebuilding")
        db.execute(sql.first())
        fun rebuild(expected: List<String>) {
            var active = true
            servePrices(source, { active }) { ready ->
                if (ready) {
                    assertEquals(expected, db.query("SELECT jpgmq.utf8(v) FROM prices_by_key ORDER BY k"))
                    active = false
                }
            }
            assertEquals(1, db.query(sql.last()).size)
        }

        put(item("a", "1"), item("b", "2"), item("a", "3"))
        rebuild(listOf("3", "2"))
        put(item("a", null))
        rebuild(listOf("2"))
        queries("cleanup").forEach(db::execute)
        queries("compaction").forEach(db::execute)
    }
}

private fun servePrices(pool: DataSource, running: () -> Boolean, ready: (Boolean) -> Unit) {
    ready(false)
    try {
        val topic = pool.connection.use { Jpgmq.openTopic(it, "prices") }
        require(topic.config.cleanupPolicy == CleanupPolicy.COMPACT)
        val config = ConsumerConfig("price-table") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
        }
        Consumer(pool, config).use { reader ->
            reader.subscribe(topic)
            while (running()) {
                val batch = try {
                    reader.poll(Duration.ofSeconds(1))
                } catch (gap: ExpiredMessagesException) {
                    ready(false)
                    reader.seekToBeginning(gap.topicPartition) { db ->
                        db.prepareStatement("DELETE FROM prices_by_key WHERE part=?").use {
                            it.setInt(1, gap.topicPartition.partition)
                            it.executeUpdate()
                        }
                    }
                    continue
                }
                if (batch.isNotEmpty()) {
                    reader.commit(batch) { db ->
                        val put = "INSERT INTO prices_by_key VALUES (?,?,?) " +
                            "ON CONFLICT (part,k) DO UPDATE SET v=excluded.v"
                        val remove = "DELETE FROM prices_by_key WHERE part=? AND k=?"
                        db.prepareStatement(put).use { upsert ->
                            db.prepareStatement(remove).use { delete ->
                                for (row in batch) {
                                    val value = row.value
                                    val sql = if (value == null) delete else upsert
                                    sql.setInt(1, row.partition)
                                    sql.setBytes(2, requireNotNull(row.key))
                                    if (value != null) sql.setBytes(3, value)
                                    sql.executeUpdate()
                                }
                            }
                        }
                    }
                }
                ready(reader.assignment().size == topic.config.partitions && reader.isCaughtUp())
            }
        }
    } finally {
        ready(false)
    }
}
