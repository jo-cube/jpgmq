package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.time.Instant
import kotlin.random.Random

internal class TimeSearchTest : CompactFixture() {
    private val p0 get() = TopicPartition(topic, 0)
    private fun micros(n: Long): Instant = Instant.ofEpochSecond(n / 1_000_000, n % 1_000_000 * 1000)
    private fun at(time: Instant) = db.execute("UPDATE clock SET at='$time'")
    private fun searcher(pool: javax.sql.DataSource = source, timeout: Duration = Duration.ofSeconds(30)) =
        Consumer(pool, ConsumerConfig("time") { automaticCleanup = false; requestTimeout = timeout })

    @Test fun `equal times give the first message and an instant between two microseconds the next`() {
        val start = Instant.parse("2026-03-01T12:00:00.000001Z")
        controlClock(listOf(topic))
        at(start)
        publish(2)
        publish()
        at(start.plusNanos(1000))
        publish()
        at(start.plusSeconds(1))
        publish(2)
        val pool = Intercept(source)
        searcher(pool).use { c ->
            fun find(time: Instant) = c.offsetsForTimes(mapOf(p0 to time)).also { assertEquals(setOf(p0), it.keys) }[p0]
            val first = OffsetAndTimestamp(0, start)
            val next = OffsetAndTimestamp(3, start.plusNanos(1000))
            val last = OffsetAndTimestamp(4, start.plusSeconds(1))
            for (time in listOf(Instant.MIN, Instant.EPOCH, start.minusNanos(1), start)) assertEquals(first, find(time))
            for (time in listOf(start.plusNanos(1), start.plusNanos(999), next.timestamp)) assertEquals(next, find(time))
            for (time in listOf(start.plusNanos(1001), last.timestamp)) assertEquals(last, find(time))
            for (time in listOf(last.timestamp.plusNanos(1), Instant.MAX)) assertNull(find(time))
        }
        assertEquals(11, pool.calls.get())
    }

    @Test fun `one trip answers any partitions of several topics each with its own time`() {
        val stream = topic
        controlClock(listOf(stream))
        val start = Instant.parse("2026-03-01T12:00:00Z")
        for (i in 0..5) {
            at(start.plusSeconds(i.toLong()))
            for (p in 0..2) publish(1, p)
        }
        state()
        put(item("a"), item("a"), item("b"))
        rotate()
        steps(2)
        val pool = Intercept(source)
        searcher(pool).use { c ->
            assertEquals(emptyMap<TopicPartition, OffsetAndTimestamp?>(), c.offsetsForTimes(emptyMap()))
            assertEquals(0, pool.calls.get())
            val wanted = (0..3).associate { TopicPartition(stream, it) to start.plusSeconds(it + 1L) } + (p0 to Instant.EPOCH)
            val found = c.offsetsForTimes(wanted)
            assertEquals(1, pool.calls.get())
            assertEquals(wanted.keys, found.keys)
            assertEquals(listOf(1L, 2L, 3L, null, 1L), wanted.keys.map { found[it]?.offset })
            assertThrows(IllegalStateException::class.java) { c.position(p0) }
        }
    }

    @Test fun `a rebalance listener starts every new partition at a time`() {
        controlClock(listOf(topic))
        val start = Instant.parse("2026-03-01T12:00:00Z")
        for (i in 0..4) {
            at(start.plusSeconds(i.toLong()))
            publish()
        }
        at(start)
        publish(2, 1)
        val target = start.plusSeconds(3)
        Consumer(source, ConsumerConfig("replay") { automaticCleanup = false }).use { c ->
            c.subscribe(topic, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    val ends = c.endOffsets(partitions)
                    for ((p, found) in c.offsetsForTimes(partitions.associateWith { target })) {
                        c.seek(p, found?.offset ?: ends.getValue(p))
                    }
                }
            })
            assertEquals(listOf(3L, 4L), c.poll(ZERO).map { it.offset })
            assertEquals(2L, c.position(TopicPartition(topic, 1)))
        }
    }

    @Test fun `a blocked search ends at the request timeout and the consumer goes on`() {
        publish()
        searcher(timeout = Duration.ofMillis(300)).use { c ->
            source.connection.use { gate ->
                gate.autoCommit = false
                gate.createStatement().use { it.execute("LOCK TABLE $log IN ACCESS EXCLUSIVE MODE") }
                val error = assertThrows(SQLException::class.java) { c.offsetsForTimes(mapOf(p0 to Instant.EPOCH)) }
                assertEquals("57014", error.sqlState)
                gate.rollback()
            }
            assertEquals(0L, c.offsetsForTimes(mapOf(p0 to Instant.EPOCH))[p0]?.offset)
        }
    }

    @ParameterizedTest @EnumSource(CleanupPolicy::class)
    fun `after the clock was set back each answer is a crossing and an earlier time misses nothing`(policy: CleanupPolicy) {
        val seed = faultSeed()
        println("time $policy seed=$seed")
        val random = Random(seed)
        topic = create(TopicConfig("t", 2) { cleanupPolicy = policy; segments = 3 })
        journal(listOf(topic))
        controlClock(listOf(topic))
        fun write(count: Int) = source.connection.use { c -> c.autoCommit = false; Publisher(source, PublisherConfig { automaticCleanup = false }).use { p ->
            repeat(count) {
                // Mostly forwards, now and then a jump back over many messages.
                val step = if (random.nextInt(25) == 0) -random.nextInt(9000) else random.nextInt(400)
                c.createStatement().use { it.execute("UPDATE clock SET at=at+$step*interval '1 millisecond'") }
                p.publish(c, List(random.nextInt(1, 4)) { PublishRecord(topic, "k${random.nextInt(60)}".toByteArray(), "v".toByteArray()) })
                c.commit()
            }
        } }
        write(40)
        rotate()
        expire(0)
        generateSequence { maintain(source) }.count()
        assertEquals("1", scalar("SELECT first_segment FROM $catalog"))
        write(120)
        rotate()
        generateSequence { maintain(source) }.count()
        write(80)
        val kept = source.connection.use { c -> c.strings("""
            SELECT concat(partition,' ',"offset",' ',(extract(epoch FROM time)*1000000)::bigint) FROM jpgmq.messages_t ORDER BY partition,"offset"
        """) }.map { row -> row!!.split(' ').map { it.toLong() } }.groupBy({ it[0].toInt() }, { it[1] to it[2] })
        val back = kept.values.maxOf { line ->
            var highest = Long.MIN_VALUE
            line.maxOf { (_, time) -> highest = maxOf(highest, time); highest - time }
        }
        assertTrue(back > 0)
        var missed = 0
        HikariDataSource(HikariConfig().apply { dataSource = source; maximumPoolSize = 2 }).use { pool -> searcher(pool).use { c ->
            fun find(time: Long) = c.offsetsForTimes(kept.keys.associate { TopicPartition(topic, it) to micros(time) })
            for (time in kept.values.flatten().map { it.second }.distinct().shuffled(random).take(60).flatMap { listOf(it, it + 1) }) {
                val found = find(time)
                val early = find(time - back)
                for ((p, line) in kept) {
                    val key = TopicPartition(topic, p)
                    val answer = found[key]
                    val index = line.indexOfFirst { it.first == answer?.offset }
                    if (answer == null) assertTrue(line.last().second < time)
                    else {
                        assertEquals(micros(line[index].second), answer.timestamp)
                        assertTrue(line[index].second >= time && (index == 0 || line[index - 1].second < time))
                    }
                    val wanted = line.filter { it.second >= time }
                    if (wanted.isNotEmpty()) {
                        if (answer == null || wanted.first().first < answer.offset) missed++
                        assertTrue(early.getValue(key)!!.offset <= wanted.first().first)
                    }
                }
            }
        } }
        println("set back by at most ${back / 1000} ms, $missed searches passed an earlier message")
    }
}
