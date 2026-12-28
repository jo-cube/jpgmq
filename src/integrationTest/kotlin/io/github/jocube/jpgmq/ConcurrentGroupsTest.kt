package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutorCompletionService
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource
import kotlin.random.Random

internal class ConcurrentGroupsTest : StorageFixture() {
    private val seed = faultSeed()
    private val claims = AtomicInteger()
    private val handovers = AtomicInteger()
    private val killed = AtomicInteger()
    private val lostReplies = AtomicInteger()
    private val groups = listOf("east", "west")
    private val topics by lazy {
        listOf(topic, create(TopicConfig("prices", 4) { cleanupPolicy = CleanupPolicy.COMPACT }),
            create(TopicConfig("offers", 4) { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }))
    }

    private fun publishRound(round: Int) {
        Publisher(source).use { publisher ->
            for (t in topics) {
                val records = List(48) { n ->
                    val key = (n % 23).toString().toByteArray()
                    val value = if (t.compacted && (n + round) % 11 == 0) null else (round * 100 + n).toString().toByteArray()
                    PublishRecord(t, key, value, partition = if (t.compacted) null else n % 4)
                }
                source.transaction { c ->
                    val stored = publisher.publish(c, records)
                    val values = stored.mapIndexed { i, row ->
                        "(${t.id},${row.partition},${row.offset},${i % 23},${records[i].value?.decodeToString()})"
                    }
                    c.createStatement().use { it.execute("INSERT INTO journal VALUES ${values.joinToString()}") }
                }
            }
        }
    }

    private fun apply(db: Connection, group: String, batch: ConsumerBatch) {
        db.createStatement().use { statement ->
            for (record in batch) {
                val t = record.topic
                val p = record.partition
                val k = record.key!!.decodeToString().toInt()
                val v = record.value?.decodeToString()?.toInt()
                val o = record.offset
                val sql = when {
                    !t.compacted -> "INSERT INTO handled(g,p,o,v) VALUES('$group',$p,$o,$v)"
                    v == null -> "DELETE FROM state WHERE g='$group' AND t=${t.id} AND p=$p AND k=$k"
                    else -> "INSERT INTO state VALUES('$group',${t.id},$p,$k,$o,$v) " +
                        "ON CONFLICT(g,t,p,k) DO UPDATE SET o=excluded.o,v=excluded.v"
                }
                statement.addBatch(sql)
            }
            statement.executeBatch()
        }
    }

    private fun checkClaims(group: String, c: Consumer) {
        val ready = c.assignment().filter { it.topic.compacted && c.isCaughtUp(it) }
        if (ready.isEmpty()) return
        val keys = ready.joinToString { "(${it.topic.id},${it.partition})" }
        // Read K, the journal and the materialized state in one snapshot.
        val delta = scalar("""
            WITH checkpoints AS (
                SELECT topic_id t,partition_id p,position FROM jpgmq.assignments a
                JOIN jpgmq.groups g ON g.id=a.group_id WHERE g.name='$group' AND (topic_id,partition_id) IN ($keys)
            ), latest AS (
                SELECT DISTINCT ON (t,p,k) t,p,k,o,v FROM journal JOIN checkpoints USING(t,p)
                WHERE o<position ORDER BY t,p,k,o DESC
            ), expected AS (SELECT * FROM latest WHERE v IS NOT NULL),
            actual AS (SELECT t,p,k,o,v FROM state JOIN checkpoints USING(t,p) WHERE g='$group')
            SELECT count(*) FROM ((TABLE expected EXCEPT TABLE actual) UNION ALL (TABLE actual EXCEPT TABLE expected)) d
        """)
        assertEquals("0", delta, "$group $keys")
        claims.addAndGet(ready.size)
    }

    private val meter = object : Intercept(source) {
        override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
            val rows = statement.executeQuery()
            if ("SET member_id=coalesce" in statement.toString()) while (rows.next()) handovers.incrementAndGet()
            return rows
        }
    }

    private fun reader(group: String, pool: DataSource, subscription: List<Topic>) =
        Consumer(pool, ConsumerConfig(group) {
            automaticCleanup = false // This test sets the initial compaction boundary.
            autoOffsetReset = AutoOffsetReset.EARLIEST
            maxPollRecords = 2
        }).also { it.subscribe(subscription) }

    @Test @Timeout(120)
    fun `simultaneous readers survive deaths lost replies killed sessions and changing subscriptions`() {
        println("groups seed=$seed")
        db.execute("""
            CREATE TABLE journal(t bigint,p int,o bigint,k int,v int,PRIMARY KEY(t,p,o));
            CREATE TABLE state(g text,t bigint,p int,k int,o bigint,v int,PRIMARY KEY(g,t,p,k));
            CREATE TABLE handled(seq bigint GENERATED ALWAYS AS IDENTITY,g text,p int,o bigint,v int,UNIQUE(g,p,o))
        """)
        publishRound(0)
        publishRound(1)
        for (t in topics.drop(1)) {
            db.execute("UPDATE jpgmq.topics SET next_run='-infinity',opened_at=now()-interval '30 days' WHERE id=${t.id}")
            repeat(10) { maintain(source) }
        }
        assertTrue(scalar("SELECT sum(compacted_to) FROM jpgmq.floors").toInt() > 0)

        // Both victims disappear with a batch outstanding. Closing cannot
        // reach the database. Expire their leases before the next join.
        for (g in groups) {
            val victim = object : DataSource by source {
                var dead = false
                override fun getConnection(): Connection {
                    if (dead) throw SQLException("Dead process")
                    return source.connection
                }
            }
            val handle = reader(g, victim, topics)
            assertTrue(handle.poll(ZERO).isNotEmpty())
            victim.dead = true
            assertThrows(SQLException::class.java) { handle.close() }
        }
        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
        val lost = scalar("SELECT count(*) FROM jpgmq.assignments WHERE member_id IS NOT NULL").toInt()
        assertTrue(lost > 0)
        val inEffects = CountDownLatch(groups.size)
        val joined = CountDownLatch(groups.size)
        val changes = CountDownLatch(groups.size)
        fun exercised() = changes.count == 0L && claims.get() >= 100 && handovers.get() > 0 &&
            killed.get() >= 90 && lostReplies.get() >= 120

        fun read(g: String, sub: List<Topic>, version: Int) {
            val random = Random(seed + g.hashCode() * 31L + version)
            val fault = CommitFault(meter)
            reader(g, fault, sub).use { c ->
                var first = true
                do {
                    val batch = c.poll(ZERO)
                    if (version == 0 && first) joined.countDown()
                    if (version < 0 && first) {
                        c.commit(batch) { tx ->
                            inEffects.countDown()
                            joined.pass()
                            apply(tx, g, batch)
                        }
                    } else if (batch.isNotEmpty()) {
                        val choice = random.nextInt(100)
                        if (choice < 18) {
                            val failure = assertThrows(SQLException::class.java) {
                                c.commit(batch) { tx ->
                                    apply(tx, g, batch)
                                    tx.createStatement().use { it.execute("SELECT pg_terminate_backend(pg_backend_pid())") }
                                }
                            }
                            assertTrue(failure.sqlState in listOf("57P01", "08006"), failure.toString())
                            killed.incrementAndGet()
                        } else {
                            val lose = choice < 46
                            val store = choice >= 24
                            if (lose) fault.commit = store
                            val result = runCatching { c.commit(batch) { tx -> apply(tx, g, batch) } }
                            if (store) result.getOrThrow() else {
                                val e = assertInstanceOf(CommitException::class.java, result.exceptionOrNull())
                                assertEquals(WriteOutcome.NOT_COMMITTED, e.outcome)
                            }
                            if (lose) {
                                assertNull(fault.commit)
                                lostReplies.incrementAndGet()
                            }
                        }
                    }
                    checkClaims(g, c)
                    first = false
                    // Each visitor must take ownership before changing its subscription.
                } while (if (version < 0) !exercised() else c.assignment().isEmpty())
            }
        }
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val completed = ExecutorCompletionService<Unit>(tasks)
            val jobs = groups.flatMap { g ->
                listOf(completed.submit { read(g, topics, -1) }, completed.submit {
                    inEffects.pass()
                    repeat(4) { version ->
                        read(g, if (version % 2 == 0) topics.reversed() else topics.take(2), version)
                    }
                    changes.countDown()
                })
            }
            try {
                inEffects.pass()
                for (round in 2..5) publishRound(round)
                repeat(jobs.size) { completed.take().get() }
            } finally {
                jobs.forEach { it.cancel(true) }
            }
        }
        for (g in groups) reader(g, meter, topics).use { c ->
            repeat(500) {
                val batch = c.poll(ZERO)
                if (batch.isNotEmpty()) c.commit(batch) { tx -> apply(tx, g, batch) }
                checkClaims(g, c)
                if (batch.isEmpty()) {
                    assertTrue(c.isCaughtUp())
                    checkClaims(g, c)
                    return@use
                }
            }
            fail<Unit>("Backlog did not drain")
        }
        val confirmed = scalar("SELECT count(*) FROM journal WHERE t=${topic.id}").toInt()
        assertEquals(confirmed * groups.size, scalar("SELECT count(*) FROM handled").toInt())
        assertEquals("0", scalar("""
            SELECT count(*) FROM (
              SELECT p,o,v,row_number() OVER (PARTITION BY g,p ORDER BY seq)-1 AS expected FROM handled
            ) events LEFT JOIN journal j ON j.t=${topic.id} AND j.p=events.p AND j.o=events.o
            WHERE events.o<>expected OR j.v IS DISTINCT FROM events.v
        """))
        println("claims=$claims handovers=$handovers lost=$lost confirmed=$confirmed groups=${groups.size} " +
            "handled=${confirmed * groups.size} killed=$killed lostReplies=$lostReplies")
        assertTrue(exercised())
    }
}
