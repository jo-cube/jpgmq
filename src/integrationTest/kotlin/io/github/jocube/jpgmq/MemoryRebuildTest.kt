package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration.ZERO
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger
import kotlin.random.Random

internal class MemoryRebuildTest : StorageFixture() {
    private val seed = System.getenv("JPGMQ_FAULT_SEED")?.toLong() ?: Random.nextLong()
    private val owners = ConcurrentHashMap<TopicPartition, Replica>()
    private val claims = AtomicInteger()
    private val handovers = AtomicInteger()
    private val losses = AtomicInteger()
    private val killed = AtomicInteger()
    private val gaps = AtomicInteger()
    private val config = ConsumerConfig("maps") {
        automaticCleanup = false // The test gates passes at a particular journal boundary.
        maxPollRecords = 9
        autoOffsetReset = AutoOffsetReset.EARLIEST
    }

    private fun publishRound(n: Int) {
        val random = Random(seed + n)
        val records = List(48) {
            val key = random.nextInt(24).toString().toByteArray()
            val value = if (it % 5 == 0) null else (100 * n + it).toString().toByteArray()
            PublishRecord(topic, value, key)
        }
        Publisher(source).use { publisher ->
            source.transaction { tx ->
                val rows = publisher.publish(tx, records).mapIndexed { i, row ->
                    val event = records[i]
                    "(${row.partition},${row.offset},${event.key!!.decodeToString()},${event.value?.decodeToString()})"
                }
                tx.createStatement().use { it.execute("INSERT INTO history VALUES ${rows.joinToString()}") }
            }
        }
    }

    private inner class Replica(id: Int) : ConsumerRebalanceListener {
        private val random = Random(seed xor id.toLong())
        private val maps = mutableMapOf<TopicPartition, MutableMap<String, String>>()
        private var dead = false
        private var fault = false
        private val pool = object : Intercept(source) {
            override fun getConnection(): Connection {
                if (dead) throw SQLException("Process gone")
                return super.getConnection()
            }

            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (fault && "WITH me AS" in statement.toString()) {
                    fault = false
                    killed.incrementAndGet()
                    connection.createStatement().use { it.execute("SELECT pg_terminate_backend(pg_backend_pid())") }
                }
                return statement.executeQuery()
            }
        }
        private val reader = Consumer(pool, config).also { it.subscribe(topic, this) }
        var member: String? = null

        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
            reader.seekToBeginning(partitions)
            for (p in partitions) {
                assertNull(owners.putIfAbsent(p, this), "simultaneous maps for $p")
                maps[p] = mutableMapOf()
                member = scalar("SELECT member_id FROM jpgmq.assignments WHERE partition_id=${p.partition}")
            }
        }

        private fun discard(partitions: Collection<TopicPartition>) {
            for (p in partitions) {
                maps.remove(p)
                owners.remove(p, this)
            }
        }

        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            handovers.addAndGet(partitions.size)
            discard(partitions)
        }

        override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
            losses.addAndGet(partitions.size)
            discard(partitions)
        }

        fun step(inject: Boolean = true) {
            fault = inject && (killed.get() == 0 || random.nextInt(4) == 0)
            val batch = try {
                reader.poll(ZERO)
            } catch (gap: ExpiredMessagesException) {
                gaps.incrementAndGet()
                maps.getValue(gap.topicPartition).clear()
                reader.seekToBeginning(gap.topicPartition)
                return
            } catch (e: SQLException) {
                if (e.sqlState !in listOf("57P01", "08006")) throw e
                return
            }
            reader.commit(batch)
            for (row in batch) {
                val map = maps.getValue(row.topicPartition)
                val key = row.key!!.decodeToString()
                if (row.value == null) map.remove(key) else map[key] = row.value.decodeToString()
            }
            for ((p, map) in maps) if (reader.isCaughtUp(p)) {
                assertSame(this, owners[p])
                val end = reader.position(p)
                val expected = db.query("""
                    SELECT k||'/'||v FROM (
                        SELECT DISTINCT ON (k) k,v FROM history WHERE p=${p.partition} AND o<$end ORDER BY k,o DESC
                    ) winners WHERE v IS NOT NULL ORDER BY k
                """)
                assertEquals(expected, map.map { "${it.key}/${it.value}" }.sortedBy { it.substringBefore('/').toInt() }, "$p at $end")
                assertEquals(member, scalar("SELECT member_id FROM jpgmq.assignments WHERE partition_id=${p.partition}"))
                claims.incrementAndGet()
            }
        }

        fun expire() {
            check(maps.isNotEmpty())
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id='$member'")
        }

        fun die() {
            dead = true
            assertThrows(SQLException::class.java) { reader.close() }
            assertTrue(maps.isEmpty())
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id='$member'")
        }

        fun close() = reader.close()
    }

    @Test @Timeout(60)
    fun `in memory owners restart under churn and every complete map matches the journal`() {
        println("maps seed=$seed")
        topic = create(TopicConfig("prices", 4) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
        })
        db.execute("CREATE TABLE history(p int,o bigint,k int,v int,PRIMARY KEY(p,o))")
        publishRound(0)
        val live = mutableListOf(Replica(0))
        try {
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                fun round(clean: Boolean = false) {
                    val jobs = live.map { r -> tasks.submit { r.step(clean) } }
                    if (clean) tasks.submit {
                        due()
                        repeat(12) { maintain(source) }
                    }.get(10, SECONDS)
                    jobs.forEach { it.get(10, SECONDS) }
                }
                repeat(8) { round() }
                repeat(6) { n ->
                    live.add(Replica(n + 1))
                    repeat(5) { round() }
                    publishRound(n + 1)
                    repeat(2) { round(true) }
                    repeat(8) { round() }
                    // Expire a drained reader before another process can take its rows.
                    live.first().expire()
                    live.first().step(false)
                    repeat(3) { round() }
                    live.removeLast().die()
                    repeat(5) { round() }
                }
                repeat(8) { round() }
            }
            val forgotten = scalar("SELECT sum(forgotten_to) FROM jpgmq.floors").toLong()
            println("claims=$claims handovers=$handovers losses=$losses killed=$killed deaths=6 gaps=$gaps forgotten=$forgotten")
            assertTrue(claims.get() > 100 && handovers.get() >= 12 && losses.get() >= 12 && killed.get() > 0 && forgotten > 0)
        } finally { live.forEach { it.close() } }
        assertTrue(owners.isEmpty())
    }
}
