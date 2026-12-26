package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.random.Random

internal class MixedTrafficTest : StorageFixture() {
    private data class Offset(val partition: Int, val n: Long)
    private val confirmed = ConcurrentHashMap<Offset, String>()
    private val missing = ConcurrentHashMap.newKeySet<Offset>()
    private val rollbacks = AtomicInteger()
    private class Rollback : RuntimeException()

    private val seed = System.getenv("JPGMQ_FAULT_SEED")?.toLong() ?: Random.nextLong()

    @Test @Timeout(28)
    fun `every stored offset has one committed effect or an explicit gap under competition`() {
        println("mixed seed=$seed")
        topic = create(TopicConfig("mixed", 4) { retention = Duration.ofMillis(450) })
        // Deliberately no uniqueness constraint. A broken fence must leave evidence.
        db.execute("CREATE TABLE effects (p int, n bigint, payload text)")
        val side = create(TopicConfig("side", 1))
        forceTakeover()
        FaultProxy(db.port).use { proxy ->
            HikariDataSource(HikariConfig().apply {
                dataSource = db.proxied(proxy.port)
                maximumPoolSize = 14
                isAutoCommit = false
                connectionTimeout = 1200
                validationTimeout = 500
            }).use { pool ->
                Publisher(pool, PublisherConfig { maxInFlightRequests = 3 }).use { publisher ->
                    source.connection.use { watch ->
                        watch.createStatement().use { s ->
                            s.execute("""
                                CREATE FUNCTION emptied() RETURNS trigger LANGUAGE plpgsql AS $$
                                BEGIN NOTIFY emptied; RETURN NEW; END $$;
                                CREATE TRIGGER emptied AFTER UPDATE OF first_segment ON jpgmq.topics
                                    FOR EACH ROW WHEN (NEW.id=${topic.id}) EXECUTE FUNCTION emptied();
                                LISTEN emptied
                            """)
                        }
                        compete(proxy, pool, publisher, side)
                        // A fault can defer rotation until the next idle check.
                        val pg = watch.unwrap(org.postgresql.PGConnection::class.java)
                        assertTrue(pg.getNotifications(15000).isNotEmpty())
                    }
                }
            }
        }
        // All remote work is over. Expire any abandoned leases and drain without faults.
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
        consumer().use { reader ->
            var steps = 0
            while (consume(reader)) check(++steps < 1000)
        }
        verifyOffsets()
    }

    private fun forceTakeover() {
        Publisher(source).use { it.publish(List(4) { PublishRecord(topic, null, "seed".toByteArray(), partition = 3) }) }
        consumer(limit = 1).use { old ->
            val batch = old.poll(ZERO)
            val later = List(2) { old.poll(ZERO) }
            try {
                old.commit(batch) { c ->
                    record(c, batch)
                    db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                    consumer().use { replacement -> assertTrue(consume(replacement)) }
                }
            } catch (e: CommitException) {
                assertEquals(WriteOutcome.NOT_COMMITTED, e.outcome)
                later.forEach { assertThrows(CommitException::class.java) { old.commit(it) } }
            }
        }
    }

    private fun compete(proxy: FaultProxy, pool: DataSource, publisher: Publisher, side: Topic) {
        val end = System.nanoTime() + SECONDS.toNanos(4)
        var killed = 0
        val random = Random(seed)
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val readers = List(4) { index ->
                tasks.submit {
                    val faults = Random(seed + index)
                    while (System.nanoTime() < end) {
                        tolerateDisconnect {
                            val config = ConsumerConfig("workers") {
                                autoOffsetReset = AutoOffsetReset.EARLIEST
                                maxPollRecords = 29 + index
                                sessionTimeout = Duration.ofMillis(1100)
                                fetchMaxBytes = if (index % 2 == 0) 512 else 4 * MIB
                            }
                            Consumer(pool, config).use { reader ->
                                reader.subscribe(topic)
                                repeat(30) {
                                    if (System.nanoTime() >= end) return@use
                                    tolerateDisconnect { consume(reader, faults.nextInt(7) == 0, 3) }
                                }
                            }
                        }
                    }
                }
            }
            val writers = List(3) { writer ->
                tasks.submit {
                    for (turn in 0 until 450) {
                        if (System.nanoTime() >= end) break
                        tolerateDisconnect { write(pool, publisher, writer, turn, side) }
                        Thread.yield()
                    }
                }
            }
            proxy.enabled = true
            try {
                while (System.nanoTime() < end) {
                    // Select a victim only after more requests crossed the proxy.
                    if (!proxy.traffic.tryAcquire(random.nextInt(140, 240), end - System.nanoTime(), java.util.concurrent.TimeUnit.NANOSECONDS)) break
                    killed += db.query("""
                        SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                        WHERE datname=current_database() AND application_name='mixed'
                        ORDER BY pid LIMIT 1 OFFSET ${random.nextInt(4)}
                    """).count { it == "t" }
                }
            } finally {
                proxy.enabled = false
            }
            for (job in writers + readers) job.get(4, SECONDS)
        }
        val faults = listOf(killed, proxy.lostRequests.get(), proxy.lostReplies.get(), proxy.late.get(), rollbacks.get())
        println("kills, lost requests, lost replies, late requests, rollbacks = $faults")
        assertTrue(faults.all { it > 0 })
    }

    private inline fun tolerateDisconnect(action: () -> Unit) {
        try {
            action()
        } catch (_: Rollback) {
            rollbacks.incrementAndGet()
        } catch (_: CommitException) {
            // Rejection or unresolved outcome. Always poll again.
        } catch (e: SQLException) {
            if (e.sqlState?.startsWith("08") != true && e.sqlState != "57P01" &&
                e !is java.sql.SQLTransientConnectionException) throw e
        }
    }

    private fun write(pool: DataSource, publisher: Publisher, writer: Int, turn: Int, side: Topic) {
        val input = List(16) { n -> PublishRecord(topic, null, "$writer-$turn-$n".toByteArray(), partition = n % 4) }
        val results = when (writer) {
            0 -> publisher.publish(input)
            1 -> {
                val receipts = input.map { publisher.send(it) }
                val other = publisher.send(PublishRecord(side, null))
                try {
                    other.get(3, SECONDS)
                    receipts.map { it.get(3, SECONDS) }
                } catch (e: ExecutionException) { throw e.cause!! }
            }
            else -> pool.transaction { publisher.publish(it, input) }
        }
        results.forEachIndexed { n, r ->
            check(confirmed.put(Offset(r.partition, r.offset), input[n].value!!.decodeToString()) == null)
        }
    }

    private fun consume(reader: Consumer, fail: Boolean = false, depth: Int = 1): Boolean {
        val pending = mutableListOf<ConsumerBatch>()
        try {
            for (i in 1..depth) {
                val batch = reader.poll(ZERO)
                if (batch.isEmpty()) break
                pending.add(batch)
            }
        } catch (gap: ExpiredMessagesException) {
            // Save the prefix first. Poll afresh for a gap that still applies.
            if (pending.isNotEmpty()) return save(reader, pending, fail)
            check(gap.from < gap.until)
            try {
                reader.seek(gap.topicPartition, gap.until)
            } catch (e: CommitException) {
                if (e.outcome != WriteOutcome.UNKNOWN) throw e
                // The range was reported even if the seek reply never arrived.
            }
            for (n in gap.from until gap.until) missing.add(Offset(gap.topicPartition.partition, n))
            return true
        } catch (failure: SQLException) {
            // A transport error on a later poll does not revoke earlier deliveries.
            // Resolve them before discarding the list or deciding to seek past a gap.
            if (pending.isNotEmpty()) save(reader, pending, fail)
            throw failure
        }
        return save(reader, pending, fail)
    }

    private fun save(reader: Consumer, pending: List<ConsumerBatch>, fail: Boolean): Boolean {
        for (batch in pending) {
            reader.commit(batch) { c ->
                record(c, batch)
                if (fail) throw Rollback()
            }
        }
        return pending.isNotEmpty()
    }

    private fun record(c: Connection, batch: ConsumerBatch) {
        val last = mutableMapOf<Int, Long>()
        c.prepareStatement("INSERT INTO effects VALUES (?,?,?)").use { s ->
            for (r in batch) {
                last.put(r.topicPartition.partition, r.offset)?.let { assertEquals(it + 1, r.offset) }
                s.setInt(1, r.topicPartition.partition)
                s.setLong(2, r.offset)
                s.setString(3, r.value!!.decodeToString())
                s.addBatch()
            }
            s.executeBatch()
        }
    }

    private fun verifyOffsets() {
        // Heads include commits whose replies the writers never received.
        val stored = db.query("SELECT next_offset FROM jpgmq.heads WHERE topic_id=${topic.id} ORDER BY partition_id")
            .flatMapIndexed { p, head -> (0 until head.toLong()).map { Offset(p, it) } }.toSet()
        val handled = mutableSetOf<Offset>()
        for (row in db.query("SELECT p||'/'||n||'/'||payload FROM effects")) {
            val (p, n, value) = row.split('/', limit = 3)
            val key = Offset(p.toInt(), n.toLong())
            check(handled.add(key)) { "Duplicate effect at $key" }
            confirmed[key]?.let { assertEquals(it, value) }
        }
        val turns = scalar("SELECT first_segment FROM jpgmq.topics WHERE id=${topic.id}").toInt()
        println("emptied=$turns stored=${stored.size} confirmed=${confirmed.size} handled=${handled.size} missing=${missing.size}")
        assertTrue(turns > 0 && confirmed.isNotEmpty() && handled.size > 1)
        assertTrue(stored.containsAll(confirmed.keys))
        assertTrue(handled.intersect(missing).isEmpty())
        assertEquals(emptySet<Offset>(), stored - handled - missing)
        assertEquals(emptySet<Offset>(), (handled + missing) - stored)
        assertEquals("0", scalar("SELECT sum(abs(distance)) FROM jpgmq.consumer_lag"))
    }
}
