package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class TopicOffsetsIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private val executor = Executors.newFixedThreadPool(8)

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
    }

    @AfterEach
    fun cleanUp() {
        try {
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(15, TimeUnit.SECONDS))
        } finally {
            if (::database.isInitialized) database.close()
        }
    }

    @Test
    fun `topics have stable identities complete partitions and exact settings`() {
        val config = TopicConfig("Events", 3, true, compactionLag = Duration.ofMillis(Long.MAX_VALUE), tombstoneRetention = Duration.ofMillis(Long.MAX_VALUE))
        val topic = topic(config)
        assertTrue(topic.id > 0)
        assertEquals(config, topic.config)
        assertEquals(topic, topic(config))
        assertNotEquals(topic.id, topic(TopicConfig("events", 1)).id)
        assertEquals(listOf("0", "1", "2"), database.query(
            "SELECT partition_id FROM jpgmq.partition_offsets WHERE topic_id = ${topic.id} ORDER BY partition_id",
        ))
        assertEquals(listOf("0", "0", "0"), database.query(
            "SELECT next_offset FROM jpgmq.partition_offsets WHERE topic_id = ${topic.id} ORDER BY partition_id",
        ))
    }

    @Test
    fun `matching topic creation does not reset counters`() {
        val config = TopicConfig("events", 2)
        val topic = topic(config)
        val key = TopicPartition(topic.id, 0)
        transaction { assertEquals(0L..6L, Jpgmq.reserveOffsets(it, mapOf(key to 7)).getValue(key)) }
        assertEquals(topic, topic(config))
        assertEquals(listOf("7", "0"), counters())
    }

    @Test
    fun `all conflicting topic settings are rejected without changes`() {
        val config = TopicConfig("events", 2)
        val topic = topic(config)
        for (conflicting in listOf(
            config.copy(partitionCount = 3),
            config.copy(compacted = true),
            config.copy(retention = Duration.ofDays(1)),
        )) {
            transaction { connection ->
                val failure = assertThrows(IllegalArgumentException::class.java) {
                    Jpgmq.createTopic(connection, conflicting)
                }
                assertTrue(failure.message.orEmpty().contains("already exists"))
            }
        }
        assertEquals(topic, topic(config))
        assertEquals(listOf("0", "0"), counters())
    }

    @Test
    fun `concurrent matching creation returns the committed winner`() {
        val config = TopicConfig("shared", 3)
        val (first, second) = raceCreation(config, config)
        assertEquals(first, second)
        assertEquals(listOf("1"), database.query("SELECT count(*) FROM jpgmq.topics"))
        assertEquals(listOf("0", "0", "0"), counters())
    }

    @Test
    fun `concurrent conflicting creation reports a conflict after the winner commits`() {
        val first = TopicConfig("shared", 2)
        val failure = assertThrows(ExecutionException::class.java) {
            raceCreation(first, first.copy(compacted = true))
        }
        assertTrue(failure.cause is IllegalArgumentException)
        assertEquals(first, topic(first).config)
        assertEquals(listOf("0", "0"), counters())
    }

    @Test
    fun `a waiting creator can win with different settings after rollback`() {
        val first = TopicConfig("shared", 1)
        val second = first.copy(partitionCount = 3, compacted = true)
        val (rolledBack, committed) = raceCreation(first, second, rollback = true)
        assertNotEquals(rolledBack.id, committed.id)
        assertEquals(second, committed.config)
        assertEquals(committed, topic(second))
        assertEquals(listOf("0", "0", "0"), counters())
    }

    @Test
    fun `topic creation and reservations belong to the caller transaction`() {
        connection().use { connection ->
            val topic = Jpgmq.createTopic(connection, TopicConfig("pending", 2))
            val key = TopicPartition(topic.id, 0)
            assertEquals(0L..3L, Jpgmq.reserveOffsets(connection, mapOf(key to 4)).getValue(key))
            assertEquals(emptyList<String>(), database.query("SELECT name FROM jpgmq.topics"))
            assertFalse(connection.isClosed)
            assertFalse(connection.autoCommit)
            connection.rollback()
        }
        assertEquals(emptyList<String>(), counters())
        assertEquals(emptyList<String>(), database.query("SELECT name FROM jpgmq.topics"))
    }

    @Test
    fun `operations reject auto commit connections`() {
        val topic = topic()
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) {
                Jpgmq.createTopic(connection, TopicConfig("invalid", 1))
            }
            assertThrows(IllegalArgumentException::class.java) {
                Jpgmq.reserveOffsets(connection, mapOf(TopicPartition(topic.id, 0) to 1))
            }
            assertTrue(connection.autoCommit)
            assertFalse(connection.isClosed)
        }
        assertEquals(listOf("events"), database.query("SELECT name FROM jpgmq.topics"))
        assertEquals(listOf("0", "0"), counters())
    }

    @Test
    fun `single and multi partition batches allocate independent contiguous ranges`() {
        val a = topic()
        val b = topic(TopicConfig("other", 1))
        val a0 = TopicPartition(a.id, 0)
        val a1 = TopicPartition(a.id, 1)
        val b0 = TopicPartition(b.id, 0)
        transaction { assertEquals(mapOf(a0 to (0L..1L)), Jpgmq.reserveOffsets(it, mapOf(a0 to 2))) }
        val counts = linkedMapOf(b0 to 4, a1 to 3, a0 to 5)
        transaction {
            val ranges = Jpgmq.reserveOffsets(it, counts)
            assertEquals(mapOf(a0 to (2L..6L), a1 to (0L..2L), b0 to (0L..3L)), ranges)
            assertEquals(listOf(a0, a1, b0), ranges.keys.toList())
            assertEquals(emptyMap<TopicPartition, LongRange>(), Jpgmq.reserveOffsets(it, emptyMap()))
        }
        assertEquals(listOf("7", "3", "4"), counters())
    }

    @Test
    fun `rollback and caller savepoints do not leave reservation gaps`() {
        val key = TopicPartition(topic().id, 0)
        connection().use { connection ->
            Jpgmq.reserveOffsets(connection, mapOf(key to 10))
            assertEquals(listOf("0", "0"), counters())
            connection.rollback()
            assertEquals(0L..1L, Jpgmq.reserveOffsets(connection, mapOf(key to 2)).getValue(key))
            val savepoint = connection.setSavepoint()
            Jpgmq.reserveOffsets(connection, mapOf(key to 7))
            connection.rollback(savepoint)
            assertEquals(2L..4L, Jpgmq.reserveOffsets(connection, mapOf(key to 3)).getValue(key))
            assertFalse(connection.isClosed)
            connection.commit()
        }
        assertEquals(listOf("5", "0"), counters())
    }

    @Test
    fun `invalid counts and missing partitions change no counters even if the caller commits`() {
        val topic = topic()
        val key = TopicPartition(topic.id, 0)
        for (counts in listOf(
            mapOf(key to 0),
            mapOf(key to -1),
            mapOf(key to 2, TopicPartition(topic.id, 1) to 0),
            mapOf(key to 2, TopicPartition(topic.id, 2) to 1),
            mapOf(key to 2, TopicPartition(Long.MAX_VALUE, 0) to 1),
        )) {
            transaction { connection ->
                assertThrows(IllegalArgumentException::class.java) { Jpgmq.reserveOffsets(connection, counts) }
            }
        }
        assertEquals(listOf("0", "0"), counters())
    }

    @Test
    fun `large batches and offset exhaustion cannot overflow or partially update a batch`() {
        val topic = topic()
        val a = TopicPartition(topic.id, 0)
        val b = TopicPartition(topic.id, 1)
        transaction {
            assertEquals(0L..(Int.MAX_VALUE.toLong() - 1), Jpgmq.reserveOffsets(it, mapOf(a to Int.MAX_VALUE))[a])
        }
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset = ${Long.MAX_VALUE - 1} WHERE partition_id = 1")
        transaction {
            assertEquals((Long.MAX_VALUE - 1)..(Long.MAX_VALUE - 1), Jpgmq.reserveOffsets(it, mapOf(b to 1))[b])
        }
        transaction { connection ->
            assertThrows(ArithmeticException::class.java) { Jpgmq.reserveOffsets(connection, mapOf(a to 3, b to 1)) }
        }
        assertEquals(listOf(Int.MAX_VALUE.toString(), Long.MAX_VALUE.toString()), counters())
    }

    @Test
    fun `reservations spanning update chunks validate every partition before writing`() {
        val topic = topic(TopicConfig("wide", 1025))
        val counts = (1024 downTo 0).associate { TopicPartition(topic.id, it) to (it % 3 + 1) }
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=${Long.MAX_VALUE} WHERE topic_id=${topic.id} AND partition_id=1024")
        transaction { connection ->
            assertThrows(ArithmeticException::class.java) { Jpgmq.reserveOffsets(connection, counts) }
            // Even committing after input/overflow rejection must not publish a partial allocation.
        }
        assertEquals("1024", database.query("SELECT count(*) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} AND next_offset=0").single())
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=partition_id*3 WHERE topic_id=${topic.id}")
        transaction { connection ->
            val ranges = Jpgmq.reserveOffsets(connection, counts)
            assertEquals(counts.keys.reversed(), ranges.keys.toList())
            counts.forEach { (key, count) ->
                val first = key.partition * 3L
                assertEquals(first until first + count, ranges.getValue(key))
            }
        }
        assertEquals("true", database.query("SELECT bool_and(next_offset=partition_id*3+partition_id%3+1)::text FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}").single())
    }

    @Test
    fun `SQL failure after an earlier update chunk rolls back the whole reservation`() {
        val topic = topic(TopicConfig("wide", 1025))
        val counts = (0..1024).associate { TopicPartition(topic.id, it) to 1 }
        database.execute("ALTER TABLE jpgmq.partition_offsets ADD CONSTRAINT late_failure CHECK (partition_id<>1024 OR next_offset=0)")
        connection().use { connection ->
            assertEquals("23514", assertThrows(SQLException::class.java) { Jpgmq.reserveOffsets(connection, counts) }.sqlState)
            assertEquals("25P02", assertThrows(SQLException::class.java) { scalar(connection, "SELECT 1") }.sqlState)
            connection.rollback()
        }
        assertEquals(listOf("0"), database.query("SELECT DISTINCT next_offset FROM jpgmq.partition_offsets"))
    }

    @Test
    fun `SQL failure in a batch aborts every counter update and allows a transaction retry`() {
        val topic = topic()
        val counts = mapOf(TopicPartition(topic.id, 0) to 2, TopicPartition(topic.id, 1) to 2)
        database.execute(
            "ALTER TABLE jpgmq.partition_offsets ADD CONSTRAINT test_failure CHECK (partition_id <> 1 OR next_offset = 0)",
        )
        connection().use { connection ->
            val failure = assertThrows(SQLException::class.java) { Jpgmq.reserveOffsets(connection, counts) }
            assertEquals("23514", failure.sqlState)
            assertEquals("25P02", assertThrows(SQLException::class.java) { scalar(connection, "SELECT 1") }.sqlState)
            connection.rollback()
            assertEquals(listOf("0", "0"), counters())
            database.execute("ALTER TABLE jpgmq.partition_offsets DROP CONSTRAINT test_failure")
            assertEquals(counts.mapValues { 0L..1L }, Jpgmq.reserveOffsets(connection, counts))
            connection.commit()
        }
        assertEquals(listOf("2", "2"), counters())
    }

    @Test
    fun `later offsets cannot reserve or commit until earlier offsets commit`() {
        assertSamePartitionWait(rollback = false)
    }

    @Test
    fun `a waiting reservation reuses offsets when the earlier transaction rolls back`() {
        assertSamePartitionWait(rollback = true)
    }

    @Test
    fun `another partition can commit while an earlier partition transaction remains open`() {
        val topic = topic()
        val a = TopicPartition(topic.id, 0)
        val b = TopicPartition(topic.id, 1)
        connection().use { first ->
            Jpgmq.reserveOffsets(first, mapOf(a to 10))
            val other = executor.submit(Callable {
                transaction { Jpgmq.reserveOffsets(it, mapOf(b to 3)).getValue(b) }
            })
            assertEquals(0L..2L, other.get(10, TimeUnit.SECONDS))
            assertEquals(listOf("0", "3"), counters())
            first.commit()
        }
        assertEquals(listOf("10", "3"), counters())
    }

    @Test
    fun `batches lock partitions in ascending order within and across topics`() {
        val a = topic()
        val b = topic(TopicConfig("other", 1))
        assertLockOrder(TopicPartition(a.id, 0), TopicPartition(a.id, 1))
        assertLockOrder(TopicPartition(a.id, 1), TopicPartition(b.id, 0))
    }

    @Test
    fun `concurrent same partition batches produce unique consecutive committed ranges`() {
        val key = TopicPartition(topic().id, 0)
        val start = CyclicBarrier(8)
        val futures = List(8) {
            executor.submit(Callable {
                transaction { connection ->
                    start.await(15, TimeUnit.SECONDS)
                    Jpgmq.reserveOffsets(connection, mapOf(key to 7)).getValue(key)
                }
            })
        }
        val ranges = futures.map { it.get(20, TimeUnit.SECONDS) }.sortedBy { it.first }
        assertEquals(List(8) { index -> (index * 7L)..(index * 7L + 6) }, ranges)
        assertEquals(listOf("56", "0"), counters())
    }

    @Test
    fun `repeatable read serialization failure requires and permits a full transaction retry`() {
        val key = TopicPartition(topic().id, 0)
        connection().use { stale ->
            stale.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            scalar(stale, "SELECT next_offset FROM jpgmq.partition_offsets WHERE partition_id = 0")
            transaction { Jpgmq.reserveOffsets(it, mapOf(key to 3)) }
            assertEquals("40001", assertThrows(SQLException::class.java) {
                Jpgmq.reserveOffsets(stale, mapOf(key to 2))
            }.sqlState)
            stale.rollback()
            assertEquals(3L..4L, Jpgmq.reserveOffsets(stale, mapOf(key to 2)).getValue(key))
            stale.commit()
        }
        assertEquals(listOf("5", "0"), counters())
    }

    @Test
    fun `database constraints reject malformed metadata and invalid counter states`() {
        val topic = topic()
        val invalid = listOf(
            "INSERT INTO jpgmq.topics (name, partition_count, compacted) VALUES ('bad name', 1, false)" to "23514",
            "INSERT INTO jpgmq.topics (name, partition_count, compacted) VALUES ('zero', 0, false)" to "23514",
            "INSERT INTO jpgmq.topics (name, partition_count, compacted) VALUES ('negative', -1, false)" to "23514",
            "INSERT INTO jpgmq.topics (name, partition_count, compacted, retention_millis) VALUES ('retention', 1, false, 0)" to "23514",
            "INSERT INTO jpgmq.topics (name, partition_count, compacted, retention_millis) VALUES ('retention', 1, false, -1)" to "23514",
            "INSERT INTO jpgmq.topics (name, partition_count, compacted) VALUES ('events', 2, false)" to "23505",
            "INSERT INTO jpgmq.partition_offsets (topic_id, partition_id, partition_count) VALUES (${topic.id}, -1, 2)" to "23514",
            "INSERT INTO jpgmq.partition_offsets (topic_id, partition_id, partition_count) VALUES (${topic.id}, 2, 2)" to "23514",
            "INSERT INTO jpgmq.partition_offsets (topic_id, partition_id, partition_count) VALUES (${topic.id}, 0, 2)" to "23505",
            "INSERT INTO jpgmq.partition_offsets (topic_id, partition_id, partition_count) VALUES (${topic.id}, 2, 3)" to "23503",
            "INSERT INTO jpgmq.partition_offsets (topic_id, partition_id, partition_count) VALUES (${Long.MAX_VALUE}, 0, 2)" to "23503",
            "UPDATE jpgmq.topics SET partition_count = 3 WHERE id = ${topic.id}" to "23503",
            "UPDATE jpgmq.partition_offsets SET next_offset = -1 WHERE topic_id = ${topic.id}" to "23514",
            "UPDATE jpgmq.partition_offsets SET next_offset = NULL WHERE topic_id = ${topic.id}" to "23502",
        )
        for ((sql, state) in invalid) {
            connection().use { connection ->
                val failure = assertThrows(SQLException::class.java) { connection.createStatement().use { it.execute(sql) } }
                assertEquals(state, failure.sqlState, sql)
                connection.rollback()
            }
        }
        assertEquals(listOf("0", "0"), counters())
    }

    private fun raceCreation(first: TopicConfig, second: TopicConfig, rollback: Boolean = false): Pair<Topic, Topic> =
        connection().use { winner ->
            val firstTopic = Jpgmq.createTopic(winner, first)
            val winnerPid = scalar(winner, "SELECT pg_backend_pid()").toInt()
            val waitingPid = CompletableFuture<Int>()
            val later = executor.submit(Callable {
                transaction { connection ->
                    waitingPid.complete(scalar(connection, "SELECT pg_backend_pid()").toInt())
                    Jpgmq.createTopic(connection, second)
                }
            })
            try {
                awaitBlocked(waitingPid.get(15, TimeUnit.SECONDS), winnerPid)
                assertFalse(later.isDone)
            } finally {
                if (rollback) winner.rollback() else winner.commit()
            }
            firstTopic to later.get(15, TimeUnit.SECONDS)
        }

    private fun assertSamePartitionWait(rollback: Boolean) {
        val key = TopicPartition(topic().id, 0)
        connection().use { earlier ->
            assertEquals(0L..1L, Jpgmq.reserveOffsets(earlier, mapOf(key to 2)).getValue(key))
            val xid = scalar(earlier, "SELECT pg_current_xact_id()::text")
            val earlierPid = scalar(earlier, "SELECT pg_backend_pid()").toInt()
            val waitingPid = CompletableFuture<Int>()
            val later = executor.submit(Callable {
                transaction { connection ->
                    waitingPid.complete(scalar(connection, "SELECT pg_backend_pid()").toInt())
                    val range = Jpgmq.reserveOffsets(connection, mapOf(key to 3)).getValue(key)
                    range to scalar(connection, "SELECT pg_xact_status('$xid'::xid8)")
                }
            })
            try {
                awaitBlocked(waitingPid.get(15, TimeUnit.SECONDS), earlierPid)
                assertFalse(later.isDone, "The later reservation must not commit while the earlier one is open")
                assertEquals(listOf("0", "0"), counters())
            } finally {
                if (rollback) earlier.rollback() else earlier.commit()
            }
            val (range, status) = later.get(15, TimeUnit.SECONDS)
            assertEquals(if (rollback) 0L..2L else 2L..4L, range)
            assertEquals(if (rollback) "aborted" else "committed", status)
        }
        assertEquals(listOf(if (rollback) "3" else "5", "0"), counters())
    }

    private fun assertLockOrder(firstKey: TopicPartition, laterKey: TopicPartition) {
        connection().use { gate ->
            Jpgmq.reserveOffsets(gate, mapOf(firstKey to 1))
            val gatePid = scalar(gate, "SELECT pg_backend_pid()").toInt()
            val waitingPid = CompletableFuture<Int>()
            val waiting = executor.submit(Callable {
                transaction { connection ->
                    waitingPid.complete(scalar(connection, "SELECT pg_backend_pid()").toInt())
                    Jpgmq.reserveOffsets(connection, linkedMapOf(laterKey to 2, firstKey to 2))
                }
            })
            try {
                awaitBlocked(waitingPid.get(15, TimeUnit.SECONDS), gatePid)
                val probe = executor.submit(Callable {
                    transaction { Jpgmq.reserveOffsets(it, mapOf(laterKey to 3)).getValue(laterKey) }
                })
                // If the reversed batch locked its input order, this independent probe would block.
                assertEquals(3L, probe.get(10, TimeUnit.SECONDS).count().toLong())
            } finally {
                gate.commit()
            }
            val ranges = waiting.get(15, TimeUnit.SECONDS)
            assertEquals(listOf(firstKey, laterKey), ranges.keys.toList())
        }
    }

    private fun awaitBlocked(waitingPid: Int, blockerPid: Int) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
        source.connection.use { observer ->
            observer.prepareStatement("SELECT ? = ANY(pg_blocking_pids(?))").use { statement ->
                statement.setInt(1, blockerPid)
                statement.setInt(2, waitingPid)
                do {
                    val blocked = statement.executeQuery().use { result -> result.next(); result.getBoolean(1) }
                    if (blocked) return
                } while (System.nanoTime() < deadline)
            }
        }
        throw AssertionError("Backend $waitingPid did not wait for backend $blockerPid")
    }

    private fun topic(config: TopicConfig = TopicConfig("events", 2)): Topic =
        transaction { Jpgmq.createTopic(it, config) }

    private fun connection(): Connection = source.connection.apply { autoCommit = false }

    private fun <T> transaction(body: (Connection) -> T): T = connection().use { connection ->
        try {
            body(connection).also { connection.commit() }
        } finally {
            connection.rollback()
        }
    }

    private fun scalar(connection: Connection, sql: String): String = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { result ->
            check(result.next())
            result.getString(1)
        }
    }

    private fun counters(): List<String> = database.query(
        "SELECT next_offset FROM jpgmq.partition_offsets ORDER BY topic_id, partition_id",
    )
}
