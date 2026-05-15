package io.jpgmq.consumer

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.TopicConfig
import io.jpgmq.producer.Producer
import io.jpgmq.producer.ProducerRecord
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID

/**
 * Integration tests for single-consumer poll-commit-resume lifecycle.
 * Requires Docker Compose Postgres 17 on port 5433.
 *
 * Tests: T018 (poll, commit, resume, latest) and T019 (watermark-safe polling).
 */
@Tag("integration")
class ConsumerIntegrationTest {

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
    private fun uniqueGroup() = "group_${UUID.randomUUID().toString().replace("-", "").take(12)}"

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
}
