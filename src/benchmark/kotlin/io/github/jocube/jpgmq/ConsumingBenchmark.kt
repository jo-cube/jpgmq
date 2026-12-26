package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.Statement
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource
import kotlin.math.ceil

internal class Sample {
    val times = mutableListOf<Long>()
    val calls = AtomicLong()
    val trips = AtomicLong()
    fun fields(): String {
        val sorted = times.sorted()
        fun percentile(f: Double) = sorted.getOrNull(ceil(sorted.size * f).toInt() - 1) ?: 0
        return "${sorted.size} ${percentile(.5)} ${percentile(.99)} $calls $trips"
    }
}

internal class Counted(private val raw: DataSource) : DataSource by raw {
    @Volatile var phase = Sample()
    override fun getConnection(): Connection {
        val counting = phase
        Meter.phase.set(counting.trips)
        val c = raw.connection
        return object : Connection by c {
            override fun createStatement(): Statement {
                val s = c.createStatement()
                return object : Statement by s {
                    override fun executeQuery(sql: String) = s.executeQuery(sql).also { counting.calls.incrementAndGet() }
                    override fun executeUpdate(sql: String) = s.executeUpdate(sql).also { counting.calls.incrementAndGet() }
                    override fun execute(sql: String) = s.execute(sql).also { counting.calls.incrementAndGet() }
                }
            }
            override fun prepareStatement(sql: String): PreparedStatement {
                val s = c.prepareStatement(sql)
                return object : PreparedStatement by s {
                    override fun executeQuery() = s.executeQuery().also { counting.calls.incrementAndGet() }
                    override fun executeUpdate() = s.executeUpdate().also { counting.calls.incrementAndGet() }
                    override fun execute() = s.execute().also { counting.calls.incrementAndGet() }
                    override fun executeBatch() = s.executeBatch().also { counting.calls.incrementAndGet() }
                }
            }
            override fun close() {
                try { c.close() } finally { Meter.phase.remove() }
            }
        }
    }
}

private class PathRun(
    private val pool: HikariDataSource,
    private val observer: Connection,
    private val proxy: Delay?,
    private val quick: Boolean,
    private val run: Int,
) {
    private val consumerPool = Counted(pool)
    private val publisherPool = Counted(pool)
    private val total = if (quick) 2000 else 100000
    private var serial = 0
    private val prefix = "p${run}${if (proxy == null) "d" else "s"}"

    private fun sql(text: String) = observer.createStatement().use { it.execute(text) }
    private fun number(text: String) = observer.createStatement().use { s ->
        s.executeQuery(text).use { r -> check(r.next()); r.getLong(1) }
    }

    private fun wal() = number("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint")

    private fun topic(name: String, slots: Int = 8): Topic = pool.connection.use { c ->
        c.autoCommit = false
        Jpgmq.createTopic(c, TopicConfig(name, 8) { segments = slots }).also { c.commit() }
    }

    private fun reader(t: Topic): Consumer =
        Consumer(consumerPool, ConsumerConfig("$prefix-g${serial++}") { automaticCleanup = false; autoOffsetReset = AutoOffsetReset.EARLIEST }).also { it.subscribe(t) }

    private fun poll(c: Consumer, wait: Duration) = c.poll(wait)
    private fun rows(b: ConsumerBatch): List<ConsumerRecord> = b

    private fun record(t: Topic, i: Int, p: Int): PublishRecord {
        val key = "key-${i.toString().padStart(8, '0')}".toByteArray()
        return PublishRecord(t, key, payload(i, null), partition = p)
    }

    private fun feed(t: Topic, n: Int, size: Int, sample: Sample? = null) {
        val pub = Publisher(publisherPool, PublisherConfig { automaticCleanup = false })
        try {
            val width = if (size == 1) 8 else size
            for (base in 0 until n step width) {
                val input = List(minOf(width, n - base)) { i ->
                    record(t, base + i, if (size == 1) i else (base / width) % 8)
                }
                val start = System.nanoTime()
                check(pub.publish(input).size == input.size)
                sample?.times?.add(System.nanoTime() - start)
            }
        } finally { pub.close() }
    }

    // Prepare eight equal-width rows per transaction outside the measured interval.
    private fun seed(t: Topic, n: Int, size: Int) {
        val pub = Publisher(publisherPool, PublisherConfig { automaticCleanup = false })
        try {
            for (base in 0 until n step size * 8) {
                val input = List(minOf(size * 8, n - base)) { i -> record(t, base + i, i / size) }
                check(pub.publish(input).size == input.size)
            }
        } finally { pub.close() }
    }

    private fun unpack(from: Topic, into: Topic) {
        // Fixture-only load. Reuse real encoded data, including the covering key prints.
        sql("""
            INSERT INTO jpgmq.log_${into.id}
                (base_offset,last_offset,appended_at,partition_id,bytes,slot,keys,vals,key_prints)
            SELECT base_offset+i-1,base_offset+i-1,appended_at,partition_id,
                   octet_length(keys[i])+octet_length(vals[i]),0,ARRAY[keys[i]],ARRAY[vals[i]],ARRAY[key_prints[i]]
            FROM jpgmq.log_${from.id} CROSS JOIN LATERAL generate_subscripts(keys,1) i;
            UPDATE jpgmq.heads h SET next_offset=s.next_offset FROM jpgmq.heads s
            WHERE h.topic_id=${into.id} AND s.topic_id=${from.id} AND h.partition_id=s.partition_id
        """)
        check(number("SELECT count(*) FROM jpgmq.log_${into.id}") == total + 500L)
    }

    private fun effects(c: Consumer, batch: ConsumerBatch) {
        fun save(connection: Connection) {
            connection.prepareStatement("INSERT INTO effects VALUES (?,?)").use { s ->
                for (r in rows(batch)) {
                    s.setInt(1, r.topicPartition.partition)
                    s.setLong(2, r.offset)
                    s.executeUpdate()
                }
            }
        }
        c.commit(batch, ::save)
    }

    private fun measure(name: String, n: Int, action: (Sample, Sample, Sample) -> Unit) {
        val poll = Sample()
        val commit = Sample()
        val publish = Sample()
        publisherPool.phase = publish
        consumerPool.phase = poll
        val initial = wal()
        val first = Meter.trips.get()
        val before = proxy?.replies?.get() ?: 0
        val start = System.nanoTime()
        action(poll, commit, publish)
        val elapsed = System.nanoTime() - start
        val turns = Meter.trips.get() - first
        val delayed = proxy?.let { it.replies.get() - before } ?: -1
        val bytes = wal() - initial
        // A heartbeat can cross an idle boundary. Preserve both observations in that case.
        if (name == "effects") commit.trips.set(turns - poll.trips.get())
        check(delayed < 0 || turns == delayed || name.startsWith("idle-")) { "Socket and proxy counts differ $turns/$delayed" }
        println("PATH $name $n $elapsed $bytes $turns $delayed ${poll.fields()} ${commit.fields()} ${publish.fields()}")
    }

    private fun drain(
        c: Consumer, n: Int, polls: Sample, commits: Sample, save: Boolean = false, offsets: LongArray = LongArray(8),
    ) {
        var count = 0
        val end = System.nanoTime() + SECONDS.toNanos(50)
        while (count < n) {
            check(System.nanoTime() < end) { "No progress at $count/$n" }
            consumerPool.phase = polls
            val start = System.nanoTime()
            val batch = poll(c, Duration.ZERO)
            polls.times.add(System.nanoTime() - start)
            if (rows(batch).isEmpty()) continue
            for (r in rows(batch)) {
                check(r.offset == offsets[r.topicPartition.partition]++ && r.value!!.size == 256)
                count++
            }
            consumerPool.phase = commits
            val ack = System.nanoTime()
            if (save) effects(c, batch) else c.commit(batch)
            commits.times.add(System.nanoTime() - ack)
        }
        check(count == n)
    }

    private fun backlog(t: Topic, name: String, n: Int, save: Boolean = false) {
        reader(t).use { c ->
            val offsets = LongArray(8)
            drain(c, 500, Sample(), Sample(), offsets = offsets)
            measure(name, n) { p, a, _ -> drain(c, n, p, a, save, offsets) }
        }
        if (save) check(number("SELECT count(*) FROM effects") == n.toLong())
    }

    private fun traffic() {
        val n = if (quick) 640 else 9600
        val t = topic("$prefix-live")
        reader(t).use { c ->
            check(rows(poll(c, Duration.ZERO)).isEmpty())
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                measure("live", n) { p, a, w ->
                    val writer = tasks.submit { feed(t, n, 32, w) }
                    drain(c, n, p, a)
                    writer.get(30, SECONDS)
                }
            }
        }
        val work = if (quick) 64 else 2000
        val e = topic("$prefix-effects")
        feed(e, work + 500, 32)
        sql("DROP TABLE IF EXISTS effects; CREATE TABLE effects (p int,n bigint, PRIMARY KEY(p,n))")
        backlog(e, "effects", work, true)
    }

    private fun idle(size: Int) {
        val t = topic("$prefix-idle-$size")
        val consumers = List(size) { reader(t) }
        try {
            consumers.forEach { check(rows(poll(it, Duration.ZERO)).isEmpty()) }
            val maintenance = Counted(pool)
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                val seconds = if (quick) 1L else if (run == 3) 22L else 19L
                measure("idle-$size", size) { _, _, w ->
                    maintenance.phase = w
                    Maintenance(maintenance).use {
                        consumers.map { c ->
                            tasks.submit { check(rows(poll(c, Duration.ofSeconds(seconds))).isEmpty()) }
                        }.forEach { f -> f.get(seconds + 5, SECONDS) }
                    }
                }
            }
        } finally { consumers.forEach { it.close() } }
    }

    fun execute() {
        val warm = topic("$prefix-warm")
        feed(warm, 2500, 32)
        reader(warm).use { drain(it, 2500, Sample(), Sample()) }
        val backlogs = listOf(1, 32, 500).associateWith { topic("rows-$it") }
        if (run == 1 && proxy == null) {
            seed(backlogs.getValue(500), total + 500, 500)
            seed(backlogs.getValue(32), total + 500, 32)
            unpack(backlogs.getValue(500), backlogs.getValue(1))
        }
        for ((size, t) in backlogs) backlog(t, "read-$size", total)
        traffic()
        rings()
        idle(1)
        idle(10)
    }

    private fun rings() {
        for (slots in listOf(4, 8)) {
            for (used in listOf(1, slots / 2, slots)) {
                val key = "$prefix-r$slots-$used"
                val t = topic(key, slots)
                val n = if (quick) 2048 else 16384
                val tag = "r$slots-$used"
                repeat(used) { part ->
                    if (part > 0) rotate(t)
                    seed(t, n / used, 32)
                }
                seed(t, 500, 32)
                repeat(2) { pass ->
                    val label = "$tag-${if (pass == 0) "fresh" else "vacuum"}"
                    if (pass == 1) sql("VACUUM (ANALYZE) jpgmq.log_${t.id}")
                    backlog(t, "$label-read", n + pass * 1024)
                    measure("$label-publish", 1024) { _, _, w -> feed(t, 1024, 32, w) }
                }
            }
            val turn = topic("$prefix-turn$slots", slots)
            feed(turn, 1024, 32)
            sql("UPDATE jpgmq.topics SET opened_at=clock_timestamp()-interval '9 days' WHERE id=${turn.id}")
            measure("turn$slots-open", 1) { _, _, _ -> repeat(3) { check(maintain(consumerPool) == turn.id) } }
            sql("UPDATE jpgmq.segments SET closed_at=clock_timestamp()-interval '9 days' WHERE topic_id=${turn.id}")
            measure("turn$slots-empty", 1) { _, _, _ -> check(maintain(consumerPool) == turn.id) }
        }
    }

    private fun rotate(t: Topic) {
        sql("UPDATE jpgmq.topics SET opened_at=clock_timestamp()-interval '9 days' WHERE id=${t.id}")
        repeat(3) { check(maintain(pool) == t.id) }
    }
}

internal object ConsumingBenchmark {
    @JvmStatic fun main(args: Array<String>) {
        val (mode, transport, index, name) = args
        require(mode in listOf("sample", "quick") && index.toInt() in 1..3)
        require(name.matches(Regex("bench_[a-f0-9]{32}")))
        val port = requireNotNull(System.getenv("JPGMQ_TEST_PORT")).toInt()
        val url = "jdbc:postgresql://127.0.0.1"
        val password = "jpgmq-test"
        val proxy = if (transport == "delay") Delay(port) else null
        proxy.use {
            val config = HikariConfig().apply {
                jdbcUrl = "$url:${proxy?.port ?: port}/$name?sslmode=disable&gssEncMode=disable&socketTimeout=30&socketFactory=${Meter::class.java.name}"
                username = name
                this.password = password
                maximumPoolSize = 8
                minimumIdle = 8
                connectionTimeout = 5000
            }
            HikariDataSource(config).use { pool ->
                Jpgmq.initialize(pool)
                List(8) { pool.connection }.forEach { it.close() }
                DriverManager.getConnection("$url:$port/$name", name, password).use { observer ->
                    PathRun(pool, observer, proxy, mode == "quick", index.toInt()).execute()
                }
            }
        }
    }
}
