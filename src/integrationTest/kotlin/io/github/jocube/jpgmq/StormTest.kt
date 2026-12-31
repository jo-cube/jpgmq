package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.postgresql.PGConnection
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.time.Instant
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutorCompletionService
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit.*
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import kotlin.random.Random

internal class StormTest {
    @Test @Timeout(15, unit = MINUTES)
    fun `operations compete on the same four partitions`() {
        // Start over with an empty database so CI can run for minutes at bounded cost.
        val deadline = System.nanoTime() + SECONDS.toNanos(System.getenv("JPGMQ_STORM_SECONDS")?.toLong() ?: 0)
        do {
            val seed = faultSeed(Random.nextLong())
            println("storm JPGMQ_FAULT_SEED=$seed")
            try {
                val round = Storm(seed)
                round.db.use { round.run() }
            } catch (failure: Throwable) {
                throw AssertionError("Storm failed with JPGMQ_FAULT_SEED=$seed", failure)
            }
        } while (System.nanoTime() < deadline)
    }
}

private class Storm(private val seed: Long) : StorageFixture() {
    private val confirmed = ConcurrentHashMap<String, String>()
    private val lookups = LookupChecks()
    private val handedOver = AtomicBoolean()
    private lateinit var topics: List<Topic>

    fun run() {
        initialize()
        topics = listOf(topic) + listOf(CleanupPolicy.COMPACT, CleanupPolicy.COMPACT_DELETE).map { policy ->
            create(TopicConfig(policy.name, 4) {
                cleanupPolicy = policy
                maxCompactionLag = Duration.ofMillis(50)
                retention = Duration.ofMillis(500)
                segments = 4
            })
        }
        journal(topics)
        db.execute("ANALYZE " + topics.joinToString { "jpgmq.log_${it.id}" })
        due() // Turn the DELETE log under writers, retaining all events for the final recount.
        db.execute("CREATE TABLE effects(seq bigserial, p int, n bigint, v text, PRIMARY KEY(p,n))")
        HikariDataSource(HikariConfig().apply {
            dataSource = source
            maximumPoolSize = 20
        }).use { pool ->
            Publisher(pool, PublisherConfig { automaticCleanup = false }).use { publisher ->
                reader(pool).use { owner ->
                    consume(owner)
                    compete(pool, publisher, owner)
                }
            }
            reader(pool).use { last -> while (consume(last)) { /* drain */ } }
        }
        verify()
    }

    private fun compete(pool: DataSource, publisher: Publisher, owner: Consumer) {
        val stop = AtomicBoolean()
        val progress = ConcurrentHashMap<String, Long>()
        val end = System.nanoTime() + SECONDS.toNanos(4)
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val results = ExecutorCompletionService<Unit>(tasks)
            fun worker(name: String, step: (Random) -> Unit) {
                progress[name] = System.nanoTime()
                results.submit {
                    val random = Random(seed + name.hashCode())
                    while (!stop.get()) {
                        step(random)
                        progress[name] = System.nanoTime()
                    }
                    progress.remove(name)
                }
            }
            repeat(6) { writer -> worker("write-$writer") { write(pool, publisher, writer, it) } }
            worker("owner") { consume(owner) }
            worker("visitor") {
                reader(pool, reverse = true).use { visitor ->
                    repeat(it.nextInt(4, 10)) {
                        consume(visitor)
                        progress["visitor"] = System.nanoTime()
                        if (visitor.assignment().isNotEmpty()) handedOver.set(true)
                    }
                }
            }
            repeat(2) { n ->
                worker("join-$n") {
                    Consumer(pool, ConsumerConfig("join-$n") { automaticCleanup = false }).use { c ->
                        c.subscribe(topic)
                        c.poll(ZERO)
                        val p = TopicPartition(topic, it.nextInt(4))
                        c.seek(p, c.committed(p))
                    }
                }
            }
            var cursor = 0L
            val cleaned = mutableSetOf<Long>()
            worker("maintain") {
                val pass = cleanupPass(pool, cursor, DEFAULT_REQUEST_TIMEOUT, 250)
                pass.failure?.let { error(it) }
                cursor = pass.id ?: 0
                pass.id?.let(cleaned::add)
                val done = pass.done
                if (done != null && done.startsWith("empty ") && !done.startsWith("empty blocked ")) {
                    // The new first segment follows the one just truncated.
                    pool.connection.use { c ->
                        val slot = c.strings("SELECT (first_segment-1)%slots FROM jpgmq.topics WHERE id=${pass.id}").single()
                        c.createStatement().use { it.execute("ANALYZE jpgmq.log_${pass.id}_$slot") }
                    }
                }
            }
            worker("lookup") { random ->
                val t = topics.random(random)
                pool.connection.use { c ->
                    pool.connection.use { judge -> lookups.run { c.look(judge, t, random) } }
                }
                Consumer(pool, ConsumerConfig("inspect") { automaticCleanup = false }).use { c ->
                    val p = TopicPartition(t, random.nextInt(4))
                    val first = c.beginningOffsets(listOf(p)).getValue(p)
                    c.offsetsForTimes(mapOf(p to Instant.EPOCH))
                    check(first <= c.endOffsets(listOf(p)).getValue(p))
                }
            }
            worker("delete") { cycle(pool) }
            try {
                // The slowest step takes 0.2 s, but 2 s on a starved server. A failed worker stays listed.
                while (progress.isNotEmpty()) {
                    results.poll(100, MILLISECONDS)?.get()
                    val now = System.nanoTime()
                    if (now >= end) stop.set(true)
                    val stalled = progress.filterValues { now - it >= SECONDS.toNanos(5) }
                    check(stalled.isEmpty()) { "No progress for five seconds: ${stalled.keys}" }
                }
            } finally {
                stop.set(true)
            }
            check(cleaned.containsAll(topics.map { it.id })) { "Cleanup visited $cleaned" }
        }
    }

    private fun write(pool: DataSource, publisher: Publisher, writer: Int, random: Random) {
        val t = if (writer >= 2) topic else topics.random(random)
        val input = List(if (writer == 0) 1 else 8) { n ->
            PublishRecord(t, random.nextInt(40).toString().toByteArray(), random.nextLong().toString().toByteArray(),
                partition = if (t.compacted) null else n % 4)
        }
        val results = when (writer) {
            0 -> listOf(publisher.publish(input.single()))
            1 -> input.map { publisher.send(it) }.map { it.get(5, SECONDS) }
            2 -> publisher.publish(input)
            3 -> pool.transaction { c ->
                val save = c.setSavepoint()
                if (random.nextBoolean()) {
                    publisher.publish(c, input)
                    c.rollback(save)
                }
                publisher.publish(c, input).also { c.releaseSavepoint(save) }
            }
            else -> pool.transaction { publisher.publish(it, input) }
        }
        check(results.size == input.size)
        results.forEachIndexed { i, r ->
            val row = input[i]
            check(r.topic == t && (row.partition == null || row.partition == r.partition))
            val key = "${r.topic.id}/${r.partition}/${r.offset}"
            check(confirmed.put(key, "${row.key!!.decodeToString()}/${row.value!!.decodeToString()}") == null) { key }
        }
    }

    private fun reader(pool: DataSource, reverse: Boolean = false) =
        Consumer(pool, ConsumerConfig("workers") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            automaticCleanup = false
        }).also { it.subscribe(if (reverse) topics.take(2).reversed() else topics.take(2)) }

    private fun consume(c: Consumer): Boolean {
        val batch = c.poll(ZERO)
        c.commit(batch) { tx ->
            val events = batch.filter { it.topic == topic }
            if (events.isNotEmpty()) tx.createStatement().use { s ->
                s.execute("INSERT INTO effects(p,n,v) VALUES " + events.joinToString {
                    "(${it.partition},${it.offset},'${it.value!!.decodeToString()}')"
                })
            }
        }
        return batch.isNotEmpty()
    }

    // A join invisible to the first lease check must win both races. Reuse a
    // committed group so a missing group lock cannot hide behind a missing row.
    private fun cycle(pool: DataSource) {
        val scratch = pool.connection.use { Jpgmq.createTopic(it, TopicConfig("scratch", 1) { segments = 3 }) }
        val group = ConsumerConfig("scratch")
        val members = Membership(pool, group, listOf(scratch))
        members.rebalance(members.join())
        for (delete in listOf("delete_group", "delete_topic")) {
            pool.connection.use { admin ->
                val pid = admin.unwrap(PGConnection::class.java).backendPID
                val sql = "SELECT jpgmq.$delete('scratch')"
                Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                    lateinit var pending: Future<String>
                    val gated = pool.beforeCommit { joining ->
                        pending = tasks.submit<String> {
                            assertThrows(SQLException::class.java, {
                                admin.createStatement().use { it.execute(sql) }
                            }, sql).sqlState
                        }
                        eventually {
                            pending.isDone || joining.strings("SELECT pg_backend_pid()=ANY(pg_blocking_pids($pid))").single() == "t"
                        }
                    }
                    val member = Membership(gated, group, listOf(scratch)).join()
                    assertEquals("55006", pending.get(5, SECONDS), sql)
                    members.rebalance(member)
                }
                admin.createStatement().use { it.execute(sql) }
            }
        }
        db.execute("SELECT jpgmq.delete_group('scratch')")
    }

    private fun verify() {
        check(handedOver.get() && lookups.answered.get() > 0)
        val history = db.query("SELECT t||'/'||p||'/'||n||'/'||jpgmq.utf8(k)||'/'||jpgmq.utf8(v) FROM history")
        assertEquals(confirmed.size, history.size)
        for (line in history) {
            val (t, p, n, k, v) = line.split('/')
            assertEquals("$k/$v", confirmed["$t/$p/$n"], line)
        }
        CompactionChecks.checkSnapshot(source, topics.drop(1))
        assertEquals("0", scalar("""
            WITH got AS (SELECT p,n,v,row_number() OVER (PARTITION BY p ORDER BY seq)-1 expected FROM effects)
            SELECT count(*) FROM got FULL JOIN (SELECT * FROM history WHERE t=${topic.id}) h USING(p,n)
            WHERE got.n IS DISTINCT FROM expected OR got.v IS DISTINCT FROM jpgmq.utf8(h.v)
        """))
        assertEquals("0", scalar("SELECT sum(abs(distance)) FROM jpgmq.consumer_lag WHERE group_name='workers' AND topic='events'"))
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.topics WHERE last_error IS NOT NULL"))
        println("confirmed=${confirmed.size} effects=${scalar("SELECT count(*) FROM effects")} lookups=${lookups.answered}")
    }
}
