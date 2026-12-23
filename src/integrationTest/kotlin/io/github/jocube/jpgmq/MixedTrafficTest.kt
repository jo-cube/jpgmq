package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class MixedTrafficTest : StorageFixture() {
    private val stored = mutableMapOf<Pair<Int, Long>, String>()
    private val committed = mutableMapOf<Pair<Int, Long>, String>()
    private val missing = mutableSetOf<Pair<Int, Long>>()
    private val next = LongArray(4)
    private var rollbacks = 0

    private fun consume(reader: Consumer, fail: Boolean = false, abandon: Boolean = false): Boolean {
        val batch = try {
            reader.poll(ZERO)
        } catch (gap: ExpiredMessagesException) {
            assertEquals(next[gap.partition], gap.from)
            assertTrue(gap.until > gap.from)
            reader.seek(gap.partition, gap.until)
            for (offset in gap.from until gap.until) check(missing.add(gap.partition to offset))
            next[gap.partition] = gap.until
            return true
        }
        if (batch.isEmpty()) return false
        if (abandon) return true
        val expected = next.copyOf()
        for (record in batch) {
            assertEquals(expected[record.partition]++, record.offset)
            assertEquals(stored.getValue(record.partition to record.offset), record.value!!.decodeToString())
        }
        try {
            reader.commit(batch) { c ->
                c.prepareStatement("INSERT INTO effects VALUES (?,?,?)").use { s ->
                    for (record in batch) {
                        s.setInt(1, record.partition)
                        s.setLong(2, record.offset)
                        s.setString(3, record.value!!.decodeToString())
                        s.addBatch()
                    }
                    s.executeBatch()
                }
                if (fail) throw Injected()
            }
        } catch (_: Injected) {
            rollbacks++
            return true
        }
        expected.copyInto(next)
        for (r in batch) check(committed.put(r.partition to r.offset, r.value!!.decodeToString()) == null)
        return true
    }

    private class Injected : RuntimeException()

    @Test @Timeout(50) fun `mixed transactions and turnover account for every offset and effect`() {
        topic = create(TopicConfig("mixed", 4, retention = Duration.ofMillis(520)))
        db.execute("CREATE TABLE effects (p int, n bigint, payload text, PRIMARY KEY(p,n))")
        HikariDataSource(HikariConfig().apply {
            dataSource = source
            maximumPoolSize = 8
            connectionTimeout = 3000
        }).use { pool ->
            Publisher(pool).use { publisher ->
                consumer(pool, limit = 11).use { a ->
                    assertTrue(a.poll(ZERO).isEmpty())
                    Executors.newVirtualThreadPerTaskExecutor().use { workers ->
                        Maintenance(pool, Duration.ofMillis(20)).use {
                            val start = System.nanoTime()
                            var round = 0
                            do {
                                val lists = List(3) { writer ->
                                    List(8) { n -> PublishRecord(topic, "$round-$writer-$n".toByteArray(), partition = n % 4) }
                                }
                                val jobs = lists.mapIndexed { writer, list ->
                                    workers.submit<List<PublishedRecord>> {
                                        when (writer) {
                                            0 -> publisher.publish(list)
                                            1 -> list.map { publisher.send(it) }.map { it.get(5, SECONDS) }
                                            else -> pool.transaction { c -> publisher.publish(c, list) }
                                        }
                                    }
                                }
                                for ((i, job) in jobs.withIndex()) {
                                    job.get(8, SECONDS).forEachIndexed { n, result ->
                                        check(stored.put(result.partition to result.offset, lists[i][n].value!!.decodeToString()) == null)
                                    }
                                }
                                when (round % 12) {
                                    0 -> consume(a, fail = true)
                                    1 -> consumer(pool, limit = 7).use { b ->
                                        consume(b)
                                        consume(a)
                                    }
                                    2 -> {
                                        consume(a, abandon = true)
                                        // Simulate a dead client after handoff. No more renewals for that UUID.
                                        db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE topic_id=${topic.id}")
                                        consumer(pool, limit = 7).use { b -> consume(b) }
                                    }
                                    else -> consume(a)
                                }
                                round++
                            } while (round < 600 && System.nanoTime() - start < SECONDS.toNanos(4))
                        }
                    }
                    var steps = 0
                    while (consume(a)) check(++steps <= stored.size + 10)
                }
            }
        }
        val turns = scalar("SELECT write_segment FROM jpgmq.topics WHERE id=${topic.id}").toInt()
        assertTrue(turns >= 4, "only $turns rotations")
        assertTrue(rollbacks > 0)
        assertTrue(missing.isNotEmpty())
        assertEquals(stored.keys, committed.keys + missing)
        assertEquals(stored.size, committed.size + missing.size)
        assertEquals(committed.map { (k, v) -> "${k.first}/${k.second}/$v" }.toSet(),
            db.query("SELECT p||'/'||n||'/'||payload FROM effects").toSet())
        assertEquals("0", scalar("SELECT sum(distance) FROM jpgmq.consumer_lag"))
        println("turns=$turns stored=${stored.size} effects=${committed.size} missing=${missing.size} rollbacks=$rollbacks")
    }
}
