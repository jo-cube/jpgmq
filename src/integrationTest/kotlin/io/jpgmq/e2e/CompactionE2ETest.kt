package io.jpgmq.e2e

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.TopicConfig
import io.jpgmq.consumer.ConsumerConfig
import io.jpgmq.internal.Naming
import io.jpgmq.producer.ProducerRecord
import io.jpgmq.retention.RetentionJob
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
import java.util.UUID

/**
 * T026: End-to-end compaction test — produce multiple versions of same keys,
 * verify consumer sees only latest; produce tombstones, run retention,
 * verify tombstones removed after retention window.
 */
@Tag("integration")
class CompactionE2ETest {

    private lateinit var client: JpgmqClient
    private lateinit var dataSource: PGSimpleDataSource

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
    }

    @AfterEach
    fun tearDown() {
        client.close()
    }

    private fun uniqueTopic() = "test_${UUID.randomUUID().toString().replace("-", "").take(12)}"
    private fun uniqueGroup() = "group_${UUID.randomUUID().toString().replace("-", "").take(12)}"

    @Test
    fun `compaction retains only latest version per key visible to consumer`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1, compacted = true, retentionMs = 2000))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        val producer = client.producer()

        // Produce multiple versions of keys A, B, C
        producer.produce(topicName, ProducerRecord(key = "A".toByteArray(), value = "A-v1".toByteArray()))
        producer.produce(topicName, ProducerRecord(key = "B".toByteArray(), value = "B-v1".toByteArray()))
        producer.produce(topicName, ProducerRecord(key = "A".toByteArray(), value = "A-v2".toByteArray()))
        producer.produce(topicName, ProducerRecord(key = "C".toByteArray(), value = "C-v1".toByteArray()))
        producer.produce(topicName, ProducerRecord(key = "B".toByteArray(), value = "B-v2".toByteArray()))
        producer.produce(topicName, ProducerRecord(key = "A".toByteArray(), value = "A-v3".toByteArray()))
        producer.close()

        // Consumer should see only the latest per key (inline compaction already deleted prior versions)
        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        try {
            val records = consumer.poll()
            // Group by key — each key should appear exactly once
            val byKey = records.groupBy { String(it.key!!) }
            assertEquals(3, byKey.size, "Should have exactly 3 unique keys")
            assertEquals("A-v3", String(byKey["A"]!!.single().value!!))
            assertEquals("B-v2", String(byKey["B"]!!.single().value!!))
            assertEquals("C-v1", String(byKey["C"]!!.single().value!!))
        } finally {
            consumer.close()
        }
    }

    @Test
    fun `tombstones are removed by retention after expiry`() = runBlocking {
        val topicName = uniqueTopic()
        val retentionMs = 2000L
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1, compacted = true, retentionMs = retentionMs))

        val producer = client.producer()

        // Produce records then tombstones
        producer.produce(topicName, ProducerRecord(key = "X".toByteArray(), value = "X-val".toByteArray()))
        producer.produce(topicName, ProducerRecord(key = "Y".toByteArray(), value = "Y-val".toByteArray()))
        // Tombstone for Y (deletes the "Y-val" record via compaction, leaves tombstone)
        producer.produce(topicName, ProducerRecord(key = "Y".toByteArray(), value = null))
        producer.close()

        // Verify tombstone exists in DB
        val table = Naming.partitionTable(topicName, 0)
        fun countTombstones(): Int = dataSource.connection.use { conn ->
            conn.prepareStatement("""SELECT COUNT(*) FROM "$table" WHERE value IS NULL""").use { stmt ->
                stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
            }
        }
        assertEquals(1, countTombstones(), "Should have 1 tombstone")

        // Wait for retention to expire
        delay(2500)

        // Run retention
        val scope = CoroutineScope(Dispatchers.Default)
        val pinnedConn = dataSource.connection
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

            // Tombstone should be gone
            assertEquals(0, countTombstones(), "Tombstone should be deleted after retention")

            // Non-tombstone record "X" should still exist
            val remainingCount = dataSource.connection.use { conn ->
                conn.prepareStatement("""SELECT COUNT(*) FROM "$table" WHERE value IS NOT NULL""").use { stmt ->
                    stmt.executeQuery().use { rs -> rs.next(); rs.getInt(1) }
                }
            }
            assertEquals(1, remainingCount, "Non-tombstone record X should survive retention")
        } finally {
            scope.cancel()
            pinnedConn.close()
        }
    }
}
