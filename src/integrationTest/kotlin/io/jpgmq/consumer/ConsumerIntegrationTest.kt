package io.jpgmq.consumer

import io.jpgmq.IntegrationTestBase
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.TopicConfig
import io.jpgmq.internal.AdvisoryLockClass
import io.jpgmq.internal.AdvisoryLocks
import io.jpgmq.internal.Naming
import io.jpgmq.producer.Producer
import io.jpgmq.producer.ProducerRecord
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test

/**
 * Integration tests for single-consumer poll-commit-resume lifecycle.
 * Requires Docker Compose Postgres on port 5433.
 *
 * Tests: T018 (poll, commit, resume, latest) and T019 (watermark-safe polling).
 */
@Tag("integration")
class ConsumerIntegrationTest : IntegrationTestBase() {

    private lateinit var producer: Producer

    @BeforeEach
    fun setUpProducer() {
        producer = client.producer()
    }

    @AfterEach
    fun tearDownProducer() {
        producer.close()
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T018: Single Consumer — poll, commit, resume from committed offset
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `poll returns records from earliest offset`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 5 records
        repeat(5) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        // Create consumer and poll
        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            assertEquals(5, records.size)
            records.forEachIndexed { i, record ->
                assertEquals(topicName, record.topicName)
                assertEquals(0, record.partitionNum)
                assertArrayEquals("k$i".toByteArray(), record.key)
                assertArrayEquals("v$i".toByteArray(), record.value)
            }
            // Offsets should be monotonically increasing
            val offsets = records.map { it.offset }
            assertEquals(offsets.sorted(), offsets)
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `resume from committed offset after consumer recreate`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 10 records
        repeat(10) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        // First consumer: poll and commit offset of record 4 (5th record)
        val consumer1 = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        val firstBatch = consumer1.poll()
        assertTrue(firstBatch.size >= 5, "Should get at least 5 records")
        // Commit after 5th record
        val fifthOffset = firstBatch[4].offset
        consumer1.commit(0, fifthOffset)
        consumer1.close()

        // Second consumer: should resume AFTER the committed offset
        val consumer2 = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val secondBatch = consumer2.poll()
            assertTrue(secondBatch.isNotEmpty(), "Should have remaining records after committed offset")
            // All records in second batch should have offset > fifthOffset
            secondBatch.forEach { record ->
                assertTrue(record.offset > fifthOffset, "offset=${record.offset} should be > committed=$fifthOffset")
            }
            assertEquals(5, secondBatch.size, "Should get remaining 5 records")
        } finally {
            consumer2.close()
        }
    }

    @Test
    fun `poll timeout returns empty list when no records`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // No records produced — poll should time out
        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 300))
        try {
            val start = System.currentTimeMillis()
            val records = consumer.poll()
            val elapsed = System.currentTimeMillis() - start

            assertTrue(records.isEmpty(), "Should return empty when no records exist")
            assertTrue(elapsed >= 250, "Should wait approximately pollTimeoutMs (elapsed=$elapsed)")
            assertTrue(elapsed < 1000, "Should not wait significantly longer than timeout (elapsed=$elapsed)")
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `LATEST group skips existing records`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Produce 5 records BEFORE creating the consumer group with LATEST
        repeat(5) { i ->
            producer.produce(topicName, ProducerRecord(key = "old$i".toByteArray(), value = "old$i".toByteArray()))
        }

        // Create group with LATEST — committed offset should be set past existing records
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.LATEST, rebalanceDelayMs = 0)
        )

        // Produce 3 more records AFTER group creation
        repeat(3) { i ->
            producer.produce(topicName, ProducerRecord(key = "new$i".toByteArray(), value = "new$i".toByteArray()))
        }

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            // Should only see the 3 new records, not the 5 old ones
            assertEquals(3, records.size, "LATEST group should only see records produced after creation")
            records.forEachIndexed { i, record ->
                assertArrayEquals("new$i".toByteArray(), record.key)
            }
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `commitAll commits multiple partitions atomically`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 4))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce records across all 4 partitions
        repeat(20) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            assertTrue(records.isNotEmpty())

            // Group by partition and commit the max offset per partition
            val maxOffsets = records.groupBy { it.partitionNum }
                .mapValues { (_, recs) -> recs.maxOf { it.offset } }

            consumer.commitAll(maxOffsets)

            // Verify: second poll returns empty (all records committed)
            val secondPoll = consumer.poll()
            assertTrue(secondPoll.isEmpty(), "After committing all offsets, no more records should be available")
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `assignedPartitions returns all partitions for single consumer`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 4))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 500))
        try {
            val assigned = consumer.assignedPartitions()
            assertEquals(setOf(0, 1, 2, 3), assigned, "Single consumer should own all 4 partitions")
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `lag reports correct values`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 5 records
        repeat(5) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            // Before poll: lag should be > 0
            val lagBefore = consumer.lag()
            assertTrue(lagBefore[0]!! > 0, "Lag should be > 0 before consuming")

            // Poll all records
            val records = consumer.poll()
            assertEquals(5, records.size)

            // Commit last offset
            consumer.commit(0, records.last().offset)

            // After commit: lag should be 0
            val lagAfter = consumer.lag()
            assertEquals(0L, lagAfter[0], "Lag should be 0 after committing all records")
        } finally {
            consumer.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T019: Watermark-Safe Polling — inflight offsets block reads
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `inflight offset blocks reads beyond watermark boundary`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 10 records (offsets 1–10)
        repeat(10) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        // Manually insert an inflight marker at offset 5 — simulating a producer
        // that has claimed offset 5 but hasn't committed its transaction yet.
        // This makes safe watermark = MIN(inflight offset) - 1 = 4
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id, acquired_at)
                   VALUES (?, ?, ?, 'test-producer', now())"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, 0)
                stmt.setLong(3, 5L)
                stmt.executeUpdate()
            }
        }

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            // Should only get records up to offset 4 (watermark = 5 - 1 = 4)
            assertTrue(records.isNotEmpty(), "Should get some records below watermark")
            records.forEach { record ->
                assertTrue(record.offset < 5, "offset=${record.offset} should be < 5 (watermark boundary)")
            }
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `no inflight allows reading all records`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 5 records — no inflight markers
        repeat(5) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            assertEquals(5, records.size, "With no inflight, all records should be visible")
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `inflight at offset 3 with records 1-10 returns only records below watermark`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 10 records
        repeat(10) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        // Inflight at offset 3 → watermark = 3 - 1 = 2
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id, acquired_at)
                   VALUES (?, ?, ?, 'test-producer', now())"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, 0)
                stmt.setLong(3, 3L)
                stmt.executeUpdate()
            }
        }

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            // Only offsets 1 and 2 should be returned (watermark = 2)
            assertTrue(records.isNotEmpty(), "Should get records below watermark")
            assertTrue(records.size <= 2, "At most 2 records visible (offsets 1,2)")
            records.forEach { record ->
                assertTrue(record.offset < 3, "offset=${record.offset} must be < 3")
            }
        } finally {
            consumer.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T024: Consumer close() — verify all resources released
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `close releases membership row and advisory locks`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 2))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 500))

        // Verify consumer is joined (membership row exists)
        val memberCountBefore = dataSource.connection.use { conn ->
            conn.prepareStatement("SELECT COUNT(*) FROM pgmq_group_members WHERE group_id = ?").use { stmt ->
                stmt.setString(1, groupId)
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }
        assertEquals(1, memberCountBefore, "Consumer should be registered as a member")

        // Close the consumer
        consumer.close()

        // Verify membership row deleted
        val memberCountAfter = dataSource.connection.use { conn ->
            conn.prepareStatement("SELECT COUNT(*) FROM pgmq_group_members WHERE group_id = ?").use { stmt ->
                stmt.setString(1, groupId)
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }
        assertEquals(0, memberCountAfter, "Membership row should be deleted after close()")

        val lockIds = (0..1).map {
            advisoryLockParts(AdvisoryLockClass.PARTITION_CONSUMER, AdvisoryLocks.partitionKey(groupId, topicName, it))
        }
        val lockCount = dataSource.connection.use { conn ->
            conn.prepareStatement(
                """SELECT COUNT(*) FROM pg_locks
                   WHERE locktype = 'advisory'
                     AND objsubid = 1
                     AND ((classid::bigint = ? AND objid::bigint = ?)
                       OR (classid::bigint = ? AND objid::bigint = ?))"""
            ).use { stmt ->
                stmt.setLong(1, lockIds[0].first)
                stmt.setLong(2, lockIds[0].second)
                stmt.setLong(3, lockIds[1].first)
                stmt.setLong(4, lockIds[1].second)
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }
        assertEquals(0, lockCount, "Partition advisory locks should be released after close()")
    }

    @Test
    fun `close is idempotent — calling twice does not throw`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 500))
        consumer.close()
        // Should not throw
        assertDoesNotThrow { consumer.close() }
    }

    @Test
    fun `consumer starts retention job for initially assigned partition`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1, retentionMs = 60_000))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 500))
        try {
            val retentionLock = advisoryLockParts(
                AdvisoryLockClass.RETENTION,
                AdvisoryLocks.retentionKey(topicName, 0)
            )
            val lockCount = dataSource.connection.use { conn ->
                conn.prepareStatement(
                    """SELECT COUNT(*) FROM pg_locks
                       WHERE locktype = 'advisory'
                         AND objsubid = 1
                         AND classid::bigint = ?
                         AND objid::bigint = ?"""
                ).use { stmt ->
                    stmt.setLong(1, retentionLock.first)
                    stmt.setLong(2, retentionLock.second)
                    stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
                }
            }
            assertEquals(1, lockCount, "Assigned consumer should start the partition retention job")
        } finally {
            consumer.close()
        }
    }

    // ═══════════════════════════════════════════════════════════════════════════════
    // T037: Connection-drop recovery — consumer triggers rejoin
    // ═══════════════════════════════════════════════════════════════════════════════

    @Test
    fun `connection drop during fetch triggers rejoin and returns empty`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce records
        repeat(5) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        val consumer = client.consumer(
            ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000, heartbeatIntervalMs = 500, sessionTimeoutMs = 2000)
        )
        try {
            // First poll should succeed (connection is fine)
            val firstPoll = consumer.poll()
            assertTrue(firstPoll.isNotEmpty(), "First poll should return records")

            // Terminate the pinned connection from the server side by finding it
            // via pg_stat_activity and issuing pg_terminate_backend
            val partitionLock = advisoryLockParts(
                AdvisoryLockClass.PARTITION_CONSUMER,
                AdvisoryLocks.partitionKey(groupId, topicName, 0)
            )
            var terminated = false
            dataSource.connection.use { conn ->
                conn.prepareStatement(
                    """SELECT pid FROM pg_stat_activity
                       WHERE pid != pg_backend_pid()
                       AND datname = 'jpgmq_test'
                       AND state = 'idle'
                       AND pid IN (
                           SELECT pid FROM pg_locks
                           WHERE locktype = 'advisory'
                             AND objsubid = 1
                             AND classid::bigint = ?
                             AND objid::bigint = ?
                       )
                       LIMIT 1"""
                ).use { stmt ->
                    stmt.setLong(1, partitionLock.first)
                    stmt.setLong(2, partitionLock.second)
                    stmt.executeQuery().use { rs ->
                        if (rs.next()) {
                            val pid = rs.getInt("pid")
                            conn.prepareStatement("SELECT pg_terminate_backend(?)").use { kill ->
                                kill.setInt(1, pid)
                                kill.execute()
                            }
                            terminated = true
                        }
                    }
                }
            }
            assertTrue(terminated, "Should terminate the consumer partition lock connection")

            delay(200)

            val secondPoll = consumer.poll()
            assertTrue(secondPoll.isEmpty(), "Poll after connection drop should return empty while recovering")

            var recoveredRecords: List<ConsumerRecord> = emptyList()
            repeat(10) {
                if (recoveredRecords.isEmpty()) {
                    delay(300)
                    recoveredRecords = consumer.poll()
                }
            }
            assertTrue(recoveredRecords.isNotEmpty(), "Consumer should reacquire the partition and poll again")
        } finally {
            consumer.close()
        }
    }

    private fun advisoryLockParts(cls: Int, key: Long): Pair<Long, Long> {
        val lockId = AdvisoryLocks.lockId(cls, key)
        return (lockId ushr 32) to (lockId and 0xffff_ffffL)
    }
}
