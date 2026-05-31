package io.jpgmq.retention

import io.jpgmq.admin.TopicConfig
import io.jpgmq.connection.ConnectionManager
import io.mockk.*
import kotlinx.coroutines.*
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet

class RetentionJobTest {

    private lateinit var conn: Connection
    private lateinit var connectionManager: ConnectionManager
    private lateinit var stmt: PreparedStatement
    private lateinit var rs: ResultSet

    @BeforeEach
    fun setUp() {
        conn = mockk(relaxed = true)
        connectionManager = mockk(relaxed = true)
        stmt = mockk(relaxed = true)
        rs = mockk(relaxed = true)
        every { connectionManager.acquirePinnedConnection() } returns conn
        every { connectionManager.releasePinnedConnection(conn) } answers {
            conn.close()
        }
        every { conn.isClosed } returns false
        every { conn.prepareStatement(any()) } returns stmt
        every { stmt.executeQuery() } returns rs
        every { rs.next() } returns true
    }

    // ─── Lock Acquisition ────────────────────────────────────────────────────

    @Test
    fun `start returns null when lock not acquired`() = runTest {
        every { rs.getBoolean(1) } returns false

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 0,
            topicConfig = TopicConfig("orders", retentionMs = 60_000L),
            connectionManager = connectionManager,
            intervalMs = 100,
            scope = this
        )

        val result = job.start()
        assertNull(result)
    }

    @Test
    fun `start returns Job when lock acquired`() = runTest {
        every { rs.getBoolean(1) } returns true

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 0,
            topicConfig = TopicConfig("orders", retentionMs = 60_000L),
            connectionManager = connectionManager,
            intervalMs = 100,
            scope = this
        )

        val result = job.start()
        assertNotNull(result)
        result!!.cancel()
        result.join()
    }

    @Test
    fun `start returns null when connection throws on lock attempt`() = runTest {
        every { conn.prepareStatement(any()) } throws RuntimeException("connection broken")

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 0,
            topicConfig = TopicConfig("orders", retentionMs = 60_000L),
            connectionManager = connectionManager,
            intervalMs = 100,
            scope = this
        )

        val result = job.start()
        assertNull(result)
    }

    // ─── Retention Loop Execution ────────────────────────────────────────────

    @Test
    fun `retention loop fires after interval delay`() = runTest {
        // Lock acquisition succeeds
        every { rs.getBoolean(1) } returns true
        // Subsequent calls are for DELETE statements
        every { stmt.executeUpdate() } returns 0

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 1,
            topicConfig = TopicConfig("orders", retentionMs = 30_000L),
            connectionManager = connectionManager,
            intervalMs = 50,
            scope = this
        )

        val coroutineJob = job.start()!!
        // Advance past one interval to trigger retention
        delay(80)
        coroutineJob.cancel()
        coroutineJob.join()

        // Verify retention SQL was called (DELETE FROM topic_orders_p1 ...)
        verify(atLeast = 1) {
            conn.prepareStatement(match { it.contains("topic_orders_p1") })
        }
    }

    @Test
    fun `inflight GC always runs regardless of retentionMs`() = runTest {
        every { rs.getBoolean(1) } returns true
        every { stmt.executeUpdate() } returns 0

        val job = RetentionJob(
            topicName = "events",
            partitionNum = 2,
            topicConfig = TopicConfig("events", retentionMs = null),
            connectionManager = connectionManager,
            intervalMs = 50,
            scope = this
        )

        val coroutineJob = job.start()!!
        delay(80)
        coroutineJob.cancel()
        coroutineJob.join()

        // Verify inflight GC SQL was called
        verify(atLeast = 1) {
            conn.prepareStatement(match { it.contains("pgmq_inflight_offsets") })
        }
    }

    @Test
    fun `no record deletion when retentionMs is null`() = runTest {
        every { rs.getBoolean(1) } returns true
        every { stmt.executeUpdate() } returns 0

        val job = RetentionJob(
            topicName = "events",
            partitionNum = 0,
            topicConfig = TopicConfig("events", retentionMs = null),
            connectionManager = connectionManager,
            intervalMs = 50,
            scope = this
        )

        val coroutineJob = job.start()!!
        delay(80)
        coroutineJob.cancel()
        coroutineJob.join()

        // Verify NO retention DELETE was issued for the partition table
        verify(exactly = 0) {
            conn.prepareStatement(match { it.contains("topic_events_p0") && it.contains("DELETE") })
        }
    }

    @Test
    fun `compacted topic only deletes tombstones`() = runTest {
        every { rs.getBoolean(1) } returns true
        every { stmt.executeUpdate() } returns 0

        val job = RetentionJob(
            topicName = "users",
            partitionNum = 0,
            topicConfig = TopicConfig("users", compacted = true, retentionMs = 10_000L),
            connectionManager = connectionManager,
            intervalMs = 50,
            scope = this
        )

        val coroutineJob = job.start()!!
        delay(80)
        coroutineJob.cancel()
        coroutineJob.join()

        // Verify SQL contains "value IS NULL" for compacted topic
        verify(atLeast = 1) {
            conn.prepareStatement(match { it.contains("value IS NULL") && it.contains("topic_users_p0") })
        }
    }

    @Test
    fun `non-compacted topic deletes all expired records`() = runTest {
        every { rs.getBoolean(1) } returns true
        every { stmt.executeUpdate() } returns 0

        val job = RetentionJob(
            topicName = "logs",
            partitionNum = 3,
            topicConfig = TopicConfig("logs", compacted = false, retentionMs = 10_000L),
            connectionManager = connectionManager,
            intervalMs = 50,
            scope = this
        )

        val coroutineJob = job.start()!!
        delay(80)
        coroutineJob.cancel()
        coroutineJob.join()

        // Verify SQL does NOT contain "value IS NULL" for non-compacted
        verify(atLeast = 1) {
            conn.prepareStatement(match { it.contains("topic_logs_p3") && !it.contains("value IS NULL") })
        }
    }

    // ─── Error Handling ──────────────────────────────────────────────────────

    @Test
    fun `loop continues after SQL exception in retention`() = runTest {
        every { rs.getBoolean(1) } returns true
        // First call throws, subsequent calls succeed
        var callCount = 0
        every { stmt.executeUpdate() } answers {
            callCount++
            if (callCount == 1) throw RuntimeException("transient error")
            0
        }

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 0,
            topicConfig = TopicConfig("orders", retentionMs = 5_000L),
            connectionManager = connectionManager,
            intervalMs = 30,
            scope = this
        )

        val coroutineJob = job.start()!!
        delay(100) // enough for 2+ iterations
        coroutineJob.cancel()
        coroutineJob.join()

        // Loop survived the error — executeUpdate was called more than once
        assertTrue(callCount > 1, "Loop should continue after transient error")
    }

    @Test
    fun `loop stops when connection is closed`() = runTest {
        every { rs.getBoolean(1) } returns true
        every { stmt.executeUpdate() } returns 0

        var loopIterations = 0
        // Connection becomes closed after first delay check
        every { conn.isClosed } answers {
            loopIterations++
            loopIterations > 2
        }

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 0,
            topicConfig = TopicConfig("orders", retentionMs = 5_000L),
            connectionManager = connectionManager,
            intervalMs = 30,
            scope = this
        )

        val coroutineJob = job.start()!!
        // Wait for loop to detect closed connection
        coroutineJob.join()
        assertTrue(coroutineJob.isCompleted)
    }

    // ─── Lock Release on Cancellation ────────────────────────────────────────

    @Test
    fun `advisory lock is released on cancellation`() = runTest {
        every { rs.getBoolean(1) } returns true
        every { stmt.executeUpdate() } returns 0

        val job = RetentionJob(
            topicName = "orders",
            partitionNum = 0,
            topicConfig = TopicConfig("orders", retentionMs = 60_000L),
            connectionManager = connectionManager,
            intervalMs = 5000,
            scope = this
        )

        val coroutineJob = job.start()!!
        delay(10)
        coroutineJob.cancel()
        coroutineJob.join()

        // Verify pg_advisory_unlock was called
        verify(atLeast = 1) {
            conn.prepareStatement(match { it.contains("pg_advisory_unlock") })
        }
    }
}
