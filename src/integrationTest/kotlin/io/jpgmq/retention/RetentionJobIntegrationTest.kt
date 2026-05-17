package io.jpgmq.retention

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.TopicConfig
import io.jpgmq.internal.AdvisoryLockClass
import io.jpgmq.internal.AdvisoryLocks
import io.jpgmq.internal.Naming
import io.jpgmq.internal.tryAdvisoryLock
import io.jpgmq.producer.Producer
import io.jpgmq.producer.ProducerRecord
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.util.UUID

/**
 * Integration tests for RetentionJob — retention deletes, inflight GC,
 * lock election, and error resilience.
 * Requires Docker Compose Postgres 17 on port 5433.
 *
 * Tasks: T008, T009, T010, T011, T034
 */
@Tag("integration")
class RetentionJobIntegrationTest {

    private lateinit var client: JpgmqClient
    private lateinit var dataSource: PGSimpleDataSource
    private lateinit var producer: Producer

    @BeforeEach
    fun setUp() {
        dataSource = PGSimpleDataSource().apply {
            serverNames = arrayOf("localhost")
            portNumbers = intArrayOf(5433)
            databaseName = "jpgmq_test"
            user = "jpgmq"
            password = "jpgmq"
        }
        client = JpgmqClient.Builder().dataSource(dataSource).build()
        producer = client.producer()
    }

    @AfterEach
    fun tearDown() {
        producer.close()
        client.close()
    }

    private fun uniqueTopic() = "test_${UUID.randomUUID().toString().replace("-", "").take(12)}"

    private fun openConnection(): Connection = dataSource.connection

    // ═══════════════════════════════════════════════════════════════════════════════
    // T008: Non-compacted topic — retention deletes expired records
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `T008 retention deletes expired records from non-compacted topic`() = runBlocking {
        val topicName = uniqueTopic()
        val retentionMs = 2000L // 2 seconds — short for testing
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = retentionMs))

        // Produce records
        repeat(5) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        // Verify records exist
        val table = Naming.partitionTable(topicName, 0)
        fun countRecords(): Int = dataSource.connection.use { conn ->
            conn.prepareStatement("""SELECT COUNT(*) FROM "$table"""").use { stmt ->
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }
        assertEquals(5, countRecords())

        // Wait for records to expire (retention = 2s)
        delay(2500)

        // Start a RetentionJob with a very short interval
        val scope = CoroutineScope(Dispatchers.Default)
        val pinnedConn = openConnection()
        try {
            val topicConfig = TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = retentionMs)
            val job = RetentionJob(
                topicName = topicName,
                partitionNum = 0,
                topicConfig = topicConfig,
                pinnedConn = pinnedConn,
                intervalMs = 100, // very short interval for testing
                scope = scope
            )

            val retentionJob = job.start()
            assertNotNull(retentionJob, "RetentionJob should acquire lock")

            // Wait for at least one retention cycle
            delay(500)

            retentionJob!!.cancel()
            retentionJob.join()

            // Verify records were deleted
            assertEquals(0, countRecords(), "All expired records should be deleted")
        } finally {
            scope.cancel()
            pinnedConn.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T009: Compacted topic — only tombstones deleted by retention
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `T009 compacted topic retention deletes only tombstones not regular records`() = runBlocking {
        val topicName = uniqueTopic()
        val retentionMs = 2000L
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1, compacted = true, retentionMs = retentionMs))

        // Produce a regular record
        producer.produce(topicName, ProducerRecord(key = "key_a".toByteArray(), value = "value_a".toByteArray()))
        // Produce a tombstone (value = null)
        producer.produce(topicName, ProducerRecord(key = "key_b".toByteArray(), value = null))
        // Produce another regular record
        producer.produce(topicName, ProducerRecord(key = "key_c".toByteArray(), value = "value_c".toByteArray()))

        val table = Naming.partitionTable(topicName, 0)

        fun countAll(): Int = dataSource.connection.use { conn ->
            conn.prepareStatement("""SELECT COUNT(*) FROM "$table"""").use { stmt ->
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }

        fun countTombstones(): Int = dataSource.connection.use { conn ->
            conn.prepareStatement("""SELECT COUNT(*) FROM "$table" WHERE value IS NULL""").use { stmt ->
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }

        // Initial state: 3 records (2 regular + 1 tombstone)
        // Note: compacted topic deletes prior records with same key on produce, so
        // key_b's earlier records are already gone. We have exactly what we produced.
        assertEquals(1, countTombstones(), "Should have 1 tombstone")
        val totalBefore = countAll()
        assertTrue(totalBefore >= 2, "Should have at least 2 records")

        // Wait for retention expiry
        delay(2500)

        // Run retention
        val scope = CoroutineScope(Dispatchers.Default)
        val pinnedConn = openConnection()
        try {
            val topicConfig = TopicConfig(topicName = topicName, partitionCount = 1, compacted = true, retentionMs = retentionMs)
            val job = RetentionJob(
                topicName = topicName,
                partitionNum = 0,
                topicConfig = topicConfig,
                pinnedConn = pinnedConn,
                intervalMs = 100,
                scope = scope
            )

            val retentionJob = job.start()
            assertNotNull(retentionJob)
            delay(500)
            retentionJob!!.cancel()
            retentionJob.join()

            // Tombstones should be deleted
            assertEquals(0, countTombstones(), "Tombstones should be deleted by retention")
            // Regular records should remain
            val remainingRecords = countAll()
            assertTrue(remainingRecords >= 2, "Non-tombstone records should survive retention (got $remainingRecords)")
        } finally {
            scope.cancel()
            pinnedConn.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T010: Inflight GC — stale markers deleted, fresh markers preserved
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `T010 inflight GC deletes stale markers but preserves fresh ones`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Insert a stale inflight marker (acquired 60 seconds ago)
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id, acquired_at)
                   VALUES (?, ?, ?, 'stale-producer', now() - interval '60 seconds')"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, 0)
                stmt.setLong(3, 100L)
                stmt.executeUpdate()
            }
        }

        // Insert a fresh inflight marker (acquired just now)
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id, acquired_at)
                   VALUES (?, ?, ?, 'fresh-producer', now())"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, 0)
                stmt.setLong(3, 200L)
                stmt.executeUpdate()
            }
        }

        // Verify both exist
        fun countInflight(): Int = dataSource.connection.use { conn ->
            conn.prepareStatement(
                """SELECT COUNT(*) FROM pgmq_inflight_offsets WHERE topic_name = ? AND partition_num = 0"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }
        assertEquals(2, countInflight())

        // Run retention (with retentionMs = null so runRetention() is a no-op, only cleanupInflight runs)
        val scope = CoroutineScope(Dispatchers.Default)
        val pinnedConn = openConnection()
        try {
            val topicConfig = TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = null)
            val job = RetentionJob(
                topicName = topicName,
                partitionNum = 0,
                topicConfig = topicConfig,
                pinnedConn = pinnedConn,
                intervalMs = 100,
                scope = scope
            )

            val retentionJob = job.start()
            assertNotNull(retentionJob)
            delay(500)
            retentionJob!!.cancel()
            retentionJob.join()

            // Only the fresh marker should remain
            assertEquals(1, countInflight(), "Only fresh inflight marker should survive GC")

            // Verify it's the fresh one (offset=200)
            dataSource.connection.use { conn ->
                conn.prepareStatement(
                    """SELECT "offset" FROM pgmq_inflight_offsets WHERE topic_name = ? AND partition_num = 0"""
                ).use { stmt ->
                    stmt.setString(1, topicName)
                    stmt.executeQuery().use { rs ->
                        assertTrue(rs.next())
                        assertEquals(200L, rs.getLong(1), "Remaining marker should be the fresh one")
                    }
                }
            }
        } finally {
            scope.cancel()
            pinnedConn.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T011: Lock election — only one instance acquires per partition
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `T011 only one retention job acquires lock per partition`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        val scope = CoroutineScope(Dispatchers.Default)
        val conn1 = openConnection()
        val conn2 = openConnection()

        try {
            val topicConfig = TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = null)

            val job1 = RetentionJob(
                topicName = topicName,
                partitionNum = 0,
                topicConfig = topicConfig,
                pinnedConn = conn1,
                intervalMs = 60_000, // long interval — won't fire during test
                scope = scope
            )

            val job2 = RetentionJob(
                topicName = topicName,
                partitionNum = 0,
                topicConfig = topicConfig,
                pinnedConn = conn2,
                intervalMs = 60_000,
                scope = scope
            )

            // First attempt succeeds
            val coroutine1 = job1.start()
            assertNotNull(coroutine1, "First retention job should acquire lock")

            // Second attempt fails (lock already held by conn1)
            val coroutine2 = job2.start()
            assertNull(coroutine2, "Second retention job should NOT acquire lock")

            // Cleanup
            coroutine1!!.cancel()
            coroutine1.join()
        } finally {
            scope.cancel()
            conn1.close()
            conn2.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T034: Retention job resilience — dropped table doesn't crash loop
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `T034 retention job survives partition table being dropped`() = runBlocking {
        val topicName = uniqueTopic()
        val retentionMs = 1000L
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = retentionMs))

        // Produce a record so the table has data
        producer.produce(topicName, ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray()))

        val scope = CoroutineScope(Dispatchers.Default)
        val pinnedConn = openConnection()

        try {
            val topicConfig = TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = retentionMs)
            val job = RetentionJob(
                topicName = topicName,
                partitionNum = 0,
                topicConfig = topicConfig,
                pinnedConn = pinnedConn,
                intervalMs = 100, // fast cycles for testing
                scope = scope
            )

            val retentionJob = job.start()
            assertNotNull(retentionJob)

            // Let a few cycles run normally
            delay(350)

            // Drop the partition table while retention is running
            val table = Naming.partitionTable(topicName, 0)
            dataSource.connection.use { conn ->
                conn.createStatement().use { stmt ->
                    stmt.execute("""DROP TABLE IF EXISTS "$table" CASCADE""")
                }
            }

            // Wait for more cycles — job should NOT crash (errors are caught)
            delay(500)

            // Job should still be active (not cancelled by an unhandled exception)
            assertTrue(retentionJob!!.isActive, "RetentionJob should survive table drop (errors are caught)")

            // Cancel cleanly
            retentionJob.cancel()
            retentionJob.join()
        } finally {
            scope.cancel()
            pinnedConn.close()
        }
    }
}
