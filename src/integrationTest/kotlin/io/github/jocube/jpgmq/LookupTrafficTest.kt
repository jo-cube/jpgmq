package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

internal class LookupChecks {
    val answered = AtomicInteger()
    val explained = AtomicInteger()

    // Judge an absence after the lookup. What was gone at any time before is still gone now.
    private fun Connection.unexplained(topic: Topic, p: Int, missing: Collection<Long>): List<String?> {
        if (missing.isEmpty()) return emptyList()
        explained.addAndGet(missing.size)
        val gone = if (!topic.compacted) "n<(SELECT first_offset FROM jpgmq.partitions WHERE topic_id=t AND partition=p)" else """
            EXISTS (SELECT FROM jpgmq.floors f WHERE topic_id=t AND partition_id=p AND (n<expired_to OR n<compacted_to AND (
                v IS NULL AND n<forgotten_to OR
                EXISTS (SELECT FROM history l WHERE l.t=m.t AND l.k=m.k AND l.p=m.p AND l.n>m.n AND l.n<f.compacted_to))))
        """
        return strings("SELECT n FROM history m WHERE t=${topic.id} AND p=$p AND n IN (${missing.joinToString()}) AND NOT $gone")
    }

    fun Connection.look(judge: Connection, topic: Topic, random: Random) {
        val p = random.nextInt(topic.config.partitions)
        val name = "'${topic.config.name}'"
        val window = random.nextInt(50, 500)
        val before = judge.history(topic, "p=$p AND n>=(SELECT max(n)-$window FROM history WHERE t=${topic.id} AND p=$p)")
        if (before.isEmpty()) return
        val chosen = before[random.nextInt(before.size)]
        val amount = random.nextInt(1, 40)
        val (call, must) = when (random.nextInt(6)) {
            0 -> "message_at($name,$p,${chosen.n})" to { _: List<Long> -> listOf(chosen) }
            1 -> "latest_messages($name,$amount,$p)" to { got: List<Long> ->
                before.filter { got.size < amount || it.n > got.min() }
            }
            2 -> "messages_since($name,${timestamp(chosen.at)},$amount,$p)" to { got: List<Long> ->
                before.filter { m ->
                    m.at >= chosen.at && (got.size < amount || m.n < got.max()) &&
                        // A clock that was set back leaves several places to start.
                        (got.isNotEmpty() && m.n >= got.min() ||
                            before.none { it.n > m.n && it.at < chosen.at && (got.isEmpty() || it.n < got.min()) })
                }
            }
            3 -> "messages_for_key($name,decode('${chosen.k}','hex'),$p)" to { _: List<Long> -> before.filter { it.k == chosen.k } }
            4 -> "latest_value($name,decode('${chosen.k}','hex'))" to { got: List<Long> ->
                before.filter { it.k == chosen.k }.takeLast(1).filter { got.isEmpty() || got.max() < it.n }
            }
            else -> "messages_since($name,${timestamp(chosen.at)},$amount)" to { _: List<Long> -> emptyList() }
        }
        val rows = messages(call).map { it!! }
        val got = rows.map { it.split('/', limit = 3) }.filter { it[0].toInt() == p }.map { it[1].toLong() }
        val offsets = rows.map { it.split('/', limit = 4) }
        assertEquals(offsets.size, offsets.distinctBy { it[0] to it[1] }.size, call)
        for ((partition, lines) in rows.groupBy { it.substringBefore('/') }) {
            val stored = judge.history(topic, "p=$partition AND n IN (${lines.joinToString { it.split('/')[1] }})").map { "$it" }.toSet()
            assertEquals(emptySet<String>(), lines.toSet() - stored, call)
        }
        val missing = must(got).map { it.n } - got.toSet()
        assertEquals(emptyList<String?>(), judge.unexplained(topic, p, missing), "$call answered $got")
        answered.incrementAndGet()
    }
}

/** Random lookups while publishers, cleaners and faults change everything they read. */
internal class LookupTrafficTest : StorageFixture() {
    private val seed = faultSeed()
    private val checks = LookupChecks()

    @Test fun `no lookup hides a stored message under faults while the tables turn`() {
        println("lookup seed=$seed")
        val topics = CleanupPolicy.entries.map {
            create(TopicConfig(it.name, 3) {
                cleanupPolicy = it
                maxCompactionLag = Duration.ofMillis(35)
                deleteRetention = Duration.ofMillis(75)
                retention = Duration.ofMillis(400)
                segments = 4
                keyLookup = it != CleanupPolicy.COMPACT_DELETE
            })
        }
        journal(topics)
        var kills = 0
        FaultProxy(db.port).use { proxy ->
            HikariDataSource(HikariConfig().apply {
                dataSource = db.proxied(proxy.port)
                maximumPoolSize = 10
                connectionTimeout = 1500
                validationTimeout = 500
            }).use { pool ->
                Publisher(pool, PublisherConfig { automaticCleanup = false }).use { publisher ->
                    val config = MaintenanceConfig { interval = Duration.ofMillis(10) }
                    val cleaners = List(3) { Maintenance(object : javax.sql.DataSource by pool {}, config) }
                    try {
                        val end = System.nanoTime() + SECONDS.toNanos(6)
                        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                            val writers = List(2) { writer ->
                                tasks.submit {
                                    val random = Random(seed + writer)
                                    while (System.nanoTime() < end) tolerateDisconnect {
                                        val t = topics[random.nextInt(3)]
                                        publisher.publish(List(random.nextInt(1, 25)) {
                                            val i = random.nextInt(70)
                                            PublishRecord(t, byteArrayOf(-1, i.toByte()), if (i % 6 == 0) null else "v$i".toByteArray())
                                        })
                                    }
                                }
                            }
                            val readers = List(3) { reader ->
                                tasks.submit {
                                    val random = Random(seed + 10 + reader)
                                    source.connection.use { judge ->
                                        while (System.nanoTime() < end) tolerateDisconnect {
                                            pool.connection.use { c ->
                                                checks.run { repeat(20) { c.look(judge, topics.random(random), random) } }
                                            }
                                        }
                                    }
                                }
                            }
                            proxy.enabled = true
                            try {
                                while (System.nanoTime() < end) {
                                    if (!proxy.traffic.tryAcquire(200, end - System.nanoTime(), java.util.concurrent.TimeUnit.NANOSECONDS)) break
                                    kills += db.query("""
                                        SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                                        WHERE datname=current_database() AND application_name='mixed' ORDER BY random() LIMIT 1
                                    """).count { it == "t" }
                                }
                            } finally { proxy.enabled = false }
                            (writers + readers).forEach { it.get(8, SECONDS) }
                        }
                    } finally { cleaners.forEach { it.close() } }
                }
            }
            val turns = db.query("SELECT first_segment FROM jpgmq.topics WHERE name<>'events' ORDER BY id").map { it.toInt() }
            println("lookups=${checks.answered} explained=${checks.explained} turns=$turns kills=$kills lostReplies=${proxy.lostReplies} stored=${scalar("SELECT count(*) FROM history")}")
            assertTrue(turns.all { it > 1 }, "$turns")
            assertTrue(checks.answered.get() > 100 && checks.explained.get() > 0 && kills > 0 && proxy.lostReplies.get() > 0)
        }
    }

    private fun tolerateDisconnect(action: () -> Unit) {
        try { action() } catch (e: Exception) {
            val cause = if (e is ExecutionException) e.cause!! else e
            if (cause is java.sql.SQLTransientConnectionException) return
            if (cause !is SQLException || cause.sqlState?.startsWith("08") != true && cause.sqlState != "57P01") throw e
        }
    }
}
