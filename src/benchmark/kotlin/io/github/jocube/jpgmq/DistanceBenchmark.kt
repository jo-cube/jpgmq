package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration.ZERO
import java.util.UUID
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

// Configuration is separate so a comparison can compile just this adapter
// against another public API without changing the workload.
internal object DistanceSettings {
    fun initialize(pool: DataSource) = Jpgmq.initialize(pool)
    fun topic(name: String, partitions: Int) = TopicConfig(name, partitions)
    fun producer(packed: Boolean) = PublisherConfig {
        automaticCleanup = false
        maxInFlightRequests = 5
        if (packed) {
            // Allow one full application window before flush, even for one topic.
            batchSize = 4000 * (256 + 64)
            linger = java.time.Duration.ofSeconds(1)
        }
    }
    fun reader(group: String) = ConsumerConfig(group) { automaticCleanup = false; autoOffsetReset = AutoOffsetReset.EARLIEST }
    fun step(pool: DataSource) = maintain(pool)
    fun headsPerStep() = 256
}

internal object DistanceBenchmark {
    @JvmStatic fun main(args: Array<String>) {
        val (mode, delay, capacity) = args
        require(mode in listOf("sample", "defaults", "smoke"))
        val ms = delay.toLong()
        val size = capacity.toInt()
        require(ms in listOf(0L, 10L, 20L) && size in listOf(1, 2, 5, 50))
        val port = requireNotNull(System.getenv("JPGMQ_TEST_PORT")).toInt()
        val name = "bench_" + UUID.randomUUID().toString().replace("-", "")
        val password = "jpgmq-test"
        val url = "jdbc:postgresql://127.0.0.1"
        DriverManager.getConnection("$url:$port/postgres", "postgres", password).use { admin ->
            admin.createStatement().use { sql ->
                sql.execute("CREATE ROLE $name LOGIN PASSWORD '$password'")
                try {
                    sql.execute("CREATE DATABASE $name OWNER $name TEMPLATE template0")
                    val direct = PGSimpleDataSource().apply {
                        setPortNumbers(intArrayOf(port))
                        setServerNames(arrayOf("127.0.0.1"))
                        databaseName = name
                        user = name
                        this.password = password
                    }
                    DistanceSettings.initialize(direct)
                    Delay(port, ms).use { proxy ->
                        val config = HikariConfig().apply {
                            jdbcUrl = "$url:${proxy.port}/$name?sslmode=disable&gssEncMode=disable&socketFactory=${Meter::class.java.name}"
                            username = name
                            this.password = password
                            maximumPoolSize = size
                            minimumIdle = minOf(size, 5)
                            connectionTimeout = 5000
                            isAutoCommit = mode != "smoke"
                        }
                        HikariDataSource(config).use { pool ->
                            List(config.minimumIdle) { pool.connection }.forEach { it.close() }
                            println("PROFILE $mode $ms $size")
                            direct.connection.use { observer ->
                                DistanceRun(observer, direct, Counted(pool), proxy).run(mode)
                            }
                        }
                    }
                } finally {
                    sql.execute("DROP DATABASE IF EXISTS $name WITH (FORCE)")
                    sql.execute("DROP ROLE $name")
                }
            }
        }
    }
}

private class DistanceRun(
    private val observer: Connection,
    private val direct: DataSource,
    private val pool: Counted,
    private val proxy: Delay,
) {
    private val payload = ByteArray(256) { it.toByte() }
    private fun record(t: Topic) = PublishRecord(t, payload, partition = 0)
    private fun topic(name: String, partitions: Int = 1): Topic {
        observer.autoCommit = false
        try {
            val topic = Jpgmq.createTopic(observer, DistanceSettings.topic(name, partitions))
            observer.commit()
            return topic
        } catch (e: Throwable) {
            observer.rollback()
            throw e
        } finally { observer.autoCommit = true }
    }

    private fun sql(query: String) = observer.createStatement().use { it.execute(query) }
    private fun number(query: String) = observer.createStatement().use { s ->
        s.executeQuery(query).use { r -> check(r.next()); r.getLong(1) }
    }
    private fun wal() = number("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint")

    private fun measure(label: String, n: Int = 1, action: () -> Unit) {
        val before = wal()
        val sample = Sample()
        pool.phase = sample
        val replies = proxy.replies.get()
        val trips = Meter.trips.get()
        val start = System.nanoTime()
        action()
        val elapsed = System.nanoTime() - start
        val turns = Meter.trips.get() - trips
        val delayed = proxy.replies.get() - replies
        val bytes = wal() - before
        println("DIST $label $n $elapsed ${sample.calls.get()} $turns $delayed $bytes")
        check(bytes in 0..128L * MIB)
    }

    fun run(mode: String) {
        val sample = mode != "smoke"
        val n = if (sample) 40000 else 4000
        if (sample) operations()
        val backlog = topic("backlog")
        Publisher(direct, PublisherConfig { automaticCleanup = false }).use { p -> repeat(n / 4000) { p.publish(List(4000) { record(backlog) }) } }
        Consumer(pool, DistanceSettings.reader("drain")).use { c ->
            c.subscribe(backlog)
            val warm = c.poll(ZERO)
            check(warm.size == 500)
            c.seek(TopicPartition(backlog, 0), 0)
            measure("drain", n) {
                var offset = 0L
                while (offset < n) {
                    val batch = c.poll(ZERO)
                    check(batch.isNotEmpty())
                    for (r in batch) check(r.offset == offset++)
                    c.commit()
                }
                check(offset == n.toLong())
            }
        }
        val profiles = if (mode == "sample") listOf(false, true) else listOf(false)
        for (packed in profiles) for (width in listOf(1, 20)) {
            val label = if (packed) "packed-$width" else "send-$width"
            val topics = List(width) { topic("$label-$it") }
            val producer = if (mode == "defaults") PublisherConfig { automaticCleanup = false } else DistanceSettings.producer(packed)
            Publisher(pool, producer).use { p ->
                fun window() {
                    val pending = List(4000) { p.send(record(topics[it % width])) }
                    p.flush()
                    pending.forEach { it.get(1, SECONDS) }
                }
                window()
                measure(label, n) { repeat(n / 4000) { window() } }
            }
            for (t in topics) check(number("SELECT next_offset FROM jpgmq.heads WHERE topic_id=${t.id}") == (n + 4000L) / width)
        }
        val ring = topic("ring", 1000)
        Publisher(direct, PublisherConfig { automaticCleanup = false }).use { it.publish(record(ring)) }
        sql("UPDATE jpgmq.topics SET opened_at='2000-01-01' WHERE id=${ring.id}")
        measure("rotate", 1000) {
            val step = DistanceSettings.headsPerStep()
            repeat(2 + (1000 + step - 1) / step) { check(DistanceSettings.step(pool) == ring.id) }
        }
        check(number("SELECT count(*) FROM jpgmq.segments WHERE topic_id=${ring.id} AND closed_at IS NOT NULL") == 1L)
        sql("UPDATE jpgmq.segments SET closed_at='2000-01-01' WHERE topic_id=${ring.id}")
        measure("empty") { check(DistanceSettings.step(pool) == ring.id) }
        check(number("SELECT first_segment FROM jpgmq.topics WHERE id=${ring.id}") == 1L)
    }

    private fun operations() {
        val t = topic("ops", 4)
        val item = record(t)
        Publisher(pool, PublisherConfig { automaticCleanup = false }).use { p ->
            p.publish(item)
            measure("single") { p.publish(item) }
            measure("batch", 500) { p.publish(List(500) { item }) }
            measure("caller") {
                pool.connection.use { c ->
                    c.autoCommit = false
                    p.publish(c, listOf(item))
                    c.rollback()
                }
            }
            measure("send") { p.send(item).get(5, SECONDS) }
        }
        val membership = Membership(pool, DistanceSettings.reader("members"), listOf(t))
        lateinit var first: Member
        lateinit var next: Member
        measure("join") { first = membership.join() }
        measure("heartbeat") { check(membership.heartbeat(first, System.nanoTime() + SECONDS.toNanos(45))) }
        measure("takeover") { next = membership.join() }
        measure("leave") { membership.rebalance(next) }
        membership.rebalance(first)
        var lose = false
        val source = object : DataSource by pool {
            override fun getConnection(): Connection {
                val c = pool.connection
                return object : Connection by c {
                    override fun prepareStatement(sql: String): PreparedStatement {
                        val s = c.prepareStatement(sql)
                        if (!lose || "SET position=h.target" !in sql) return s
                        lose = false
                        return object : PreparedStatement by s {
                            override fun executeQuery(): ResultSet {
                                s.executeQuery().close()
                                throw SQLException("Lost reply", "08006")
                            }
                        }
                    }
                }
            }
        }
        Consumer(source, DistanceSettings.reader("ops")).use { c ->
            c.subscribe(t)
            c.poll(ZERO)
            measure("seek") { c.seek(TopicPartition(t, 0), 0) }
            measure("poll") { check(c.poll(ZERO).size == 500) }
            measure("commit") { c.commit() }
            measure("duplicate") { c.commit() }
            lateinit var batch: ConsumerBatch
            measure("suffix") { batch = c.poll(ZERO) }
            measure("block") { c.commit(batch) {} }
            measure("beginning") { c.seekToBeginning(TopicPartition(t, 0)) }
            c.poll(ZERO)
            lose = true
            measure("lost") { c.commit() }
            check(!lose)
            c.seek(TopicPartition(t, 0), 0)
            sql("TRUNCATE jpgmq.log_${t.id}_0")
            measure("gap") { check(runCatching { c.poll(ZERO) }.exceptionOrNull() is ExpiredMessagesException) }
        }
    }
}
