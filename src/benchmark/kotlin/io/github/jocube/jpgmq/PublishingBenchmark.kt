package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.sql.Connection
import java.sql.DriverManager
import java.sql.PreparedStatement
import java.time.Duration
import java.util.Random
import java.util.UUID
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.math.ceil

private data class Case(
    val name: String,
    val calls: Int,
    val size: Int = 1,
    val writers: Int = 1,
    val random: Boolean = false,
    val async: Boolean = false,
    val defaults: Boolean = false,
    val topics: Int = 1,
)

private val cases = listOf(
    Case("one-json", 600), Case("one-random", 600, random = true),
    Case("eight-json", 1600, writers = 8), Case("32-json", 300, 32),
    Case("32-random", 300, 32, random = true), Case("500-json", 100, 500),
    Case("send-json", 40000, async = true),
    Case("send-default", 40000, async = true, defaults = true),
    Case("send-alternating", 40000, async = true, defaults = true, topics = 2),
)

internal fun payload(n: Int, random: Random?): ByteArray {
    if (random != null) return ByteArray(256).also(random::nextBytes)
    val json = """{"event":"order.updated","id":$n,"customer":${n % 173},"state":"shipped","destination":"Bengaluru","notes":""""
    return (json + "Delivery requested during normal business hours. ".repeat(4).take(254 - json.length) + "\"}").toByteArray()
}

private fun Connection.wal(): Long = createStatement().use { statement ->
    statement.executeQuery("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'0/0')::bigint").use {
        check(it.next())
        it.getLong(1)
    }
}

private fun runCase(c: Case, quick: Boolean, pool: HikariDataSource, observer: Connection, delay: Delay?) {
    val count = if (quick) minOf(c.calls, if (c.async) 1500 else if (c.size == 500) 4 else 24) else c.calls
    val warmup = if (c.async) minOf(count, 5000) else maxOf(c.writers * 8, count / 5)
    val partitions = if (c.size == 500) 8 else 1
    val topics = pool.connection.use { db ->
        db.autoCommit = false
        List(c.topics) { i -> Jpgmq.createTopic(db, TopicConfig("${c.name}-$i", partitions)) }.also { db.commit() }
    }
    val rng = if (c.random) Random(16) else null
    val data = List(maxOf(count, warmup)) { call ->
        List(c.size) { row ->
            val n = call * c.size + row
            val key = "key-${n.toString().padStart(8, '0')}".toByteArray()
            PublishRecord(topics[call % c.topics], key, payload(n, rng), partition = row % partitions)
        }
    }
    val durations = LongArray(maxOf(count, warmup))
    val statements = AtomicInteger()
    val source = object : DataSource by pool {
        override fun getConnection(): Connection {
            val db = pool.connection
            return object : Connection by db {
                override fun prepareStatement(sql: String): PreparedStatement {
                    val statement = db.prepareStatement(sql)
                    return object : PreparedStatement by statement {
                        override fun executeQuery() = statement.executeQuery().also { statements.incrementAndGet() }
                    }
                }
            }
        }
    }
    val producer = if (c.defaults) Publisher(source)
        else Publisher(source, PublisherConfig {
            linger = Duration.ofMillis(5)
            batchSize = 1048576
        })
    fun saturated(total: Int) {
        val pending = ArrayDeque<SendFuture>()
        for (index in 0 until total) {
            durations[index] = System.nanoTime()
            pending.addLast(producer.send(data[index].single()))
            if (pending.size == 4000) {
                val oldest = index - pending.size + 1
                check(pending.removeFirst().get(30, SECONDS).partition == 0)
                durations[oldest] = System.nanoTime() - durations[oldest]
            }
        }
        producer.flush()
        for (index in total - pending.size until total) {
            check(pending.removeFirst().get(30, SECONDS).partition == 0)
            durations[index] = System.nanoTime() - durations[index]
        }
    }
    val workers = Executors.newFixedThreadPool(c.writers)
    fun run(total: Int) {
        if (c.async) return saturated(total)
        val start = CyclicBarrier(c.writers)
        List(c.writers) { id ->
            workers.submit {
                start.await(10, SECONDS)
                for (index in id until total step c.writers) {
                    val begin = System.nanoTime()
                    check(producer.publish(data[index]).size == c.size)
                    durations[index] = System.nanoTime() - begin
                }
            }
        }.forEach { it.get(70, SECONDS) }
    }
    try {
        run(warmup)
        statements.set(0)
        val before = observer.wal()
        val turns = Meter.trips.get()
        val replies = delay?.replies?.get()
        val begin = System.nanoTime()
        run(count)
        val elapsed = System.nanoTime() - begin
        val trips = Meter.trips.get() - turns
        val ready = if (delay == null) -1L else delay.replies.get() - replies!!
        val wal = observer.wal() - before
        val messages = count * c.size
        val sorted = durations.copyOf(count).sortedArray()
        fun percentile(p: Double) = sorted[ceil(p * count).toInt() - 1]
        val stored = observer.createStatement().use { s ->
            topics.sumOf { topic ->
                s.executeQuery("SELECT sum(next_offset) FROM jpgmq.heads WHERE topic_id=${topic.id}").use {
                    check(it.next())
                    it.getLong(1).also { n -> check(n == (warmup + count).toLong() * c.size / c.topics) }
                }
            }
        }
        check(if (c.async) statements.get() in 1..count else statements.get() == count)
        check(stored == (warmup + count).toLong() * c.size)
        check(wal in 1..(128L shl 20) && trips > 0 && sorted.first() > 0)
        println(listOf("RESULT", c.name, count, messages, wal, elapsed, percentile(.50), percentile(.99), trips, ready, stored, statements.get()).joinToString(" "))
    } finally {
        workers.shutdownNow()
        producer.close()
    }
}

internal object PublishingBenchmark {
    @JvmStatic fun main(args: Array<String>) {
        val quick = args.isEmpty() || args.first() == "quick"
        require(quick || args.first() == "sample")
        val requested = args.drop(1) - "delay"
        val selected = if (requested.isEmpty()) cases else requested.map { name -> cases.single { it.name == name } }
        val port = System.getenv("JPGMQ_TEST_PORT")?.toInt() ?: 55432
        val name = "bench_" + UUID.randomUUID().toString().replace("-", "")
        val password = "jpgmq-test"
        val url = "jdbc:postgresql://127.0.0.1"
        DriverManager.getConnection("$url:$port/postgres", "postgres", password).use { admin ->
            admin.createStatement().use { sql ->
                sql.execute("CREATE ROLE $name LOGIN PASSWORD '$password'")
                try {
                    sql.execute("CREATE DATABASE $name OWNER $name TEMPLATE template0")
                    val latency = if ("delay" in args) Delay(port) else null
                    latency.use {
                        val target = latency?.port ?: port
                        val config = HikariConfig().apply {
                            jdbcUrl = "$url:$target/$name?sslmode=disable&gssEncMode=disable&socketTimeout=30&socketFactory=${Meter::class.java.name}"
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
                                for (case in selected) runCase(case, quick, pool, observer, latency)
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
