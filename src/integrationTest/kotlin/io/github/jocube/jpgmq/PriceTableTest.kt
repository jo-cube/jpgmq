package io.github.jocube.jpgmq

import example.followPrices
import example.priceTable
import example.watchPrices
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.io.File
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class PriceTableTest : CompactFixture() {
    @Test fun `the snapshot waits for an abandoned partition even after catching up on another`() {
        topic = create(TopicConfig("prices", 2) { cleanupPolicy = CleanupPolicy.COMPACT })
        val keys = List(2) { keyFor(it)!!.decodeToString() }
        put(item(keys[0], "10"), item(keys[1], "20"))
        val group = Membership(source, ConsumerConfig("initial-prices"), listOf(topic))
        val old = group.join()
        val snapshot = FutureTask { priceTable(source, topic, "initial-prices") }
        val worker = Thread.startVirtualThread(snapshot)
        try {
            eventually { scalar("SELECT count(next_member_id) FROM jpgmq.assignments") == "1" }
            group.release(old, mapOf(TopicPartition(topic, 1) to 1L))
            eventually { scalar("SELECT count(*) FROM jpgmq.assignments WHERE restarts=1 AND position=1") == "1" }
            assertFalse(snapshot.isDone)
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id='${old.id}'")
            assertEquals(mapOf(keys[0] to 10, keys[1] to 20), snapshot.get(6, SECONDS))
        } finally {
            worker.interrupt()
            worker.join(5000)
        }
    }

    @Test fun `a live copy follows a deletion after its first snapshot and withdraws on close`() {
        topic = create(TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        put(item("tea", "3"))
        var current: Map<String, Int>? = null
        var published = false
        var deleted = false
        val deadline = System.nanoTime() + SECONDS.toNanos(6)
        watchPrices(source, topic, "shop-1", { !deleted && System.nanoTime() < deadline }) { snapshot ->
            current = snapshot
            if (!published && snapshot != null) {
                assertEquals(mapOf("tea" to 3), snapshot)
                put(item("tea", null))
                published = true
            } else if (snapshot != null && snapshot.isEmpty()) deleted = true
        }
        assertTrue(deleted)
        assertNull(current)
    }

    @Test fun `a failed price watcher withdraws and rebuilds even the previously saved keys`() {
        topic = create(TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        put(item("tea", "3"))
        val seen = mutableListOf<Map<String, Int>?>()
        val deadline = System.nanoTime() + SECONDS.toNanos(10)
        followPrices(source, topic, "shop-1", { seen.count { it != null } < 2 && System.nanoTime() < deadline }) { snapshot ->
            seen.add(snapshot)
            if (snapshot != null && "milk" !in snapshot) {
                put(item("milk", "4"))
                throw SQLException("Lost the connection after saving the tea offset", "08006")
            }
        }
        assertEquals(listOf(mapOf("tea" to 3), mapOf("tea" to 3, "milk" to 4)), seen.filterNotNull())
        assertNull(seen[seen.indexOfFirst { it != null } + 1])
        assertNull(seen.last())
    }

    @Test fun `the guide keeps the table and position together across restarts and deletes`() {
        topic = create(TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        val sql = File("docs/rebuilding.md").readText()
            .split("```sql").drop(1).map { it.substringBefore("```") }
        assertEquals(2, sql.size)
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
