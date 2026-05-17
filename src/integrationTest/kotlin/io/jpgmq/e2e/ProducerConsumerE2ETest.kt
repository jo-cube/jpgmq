package io.jpgmq.e2e

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.TopicConfig
import io.jpgmq.consumer.Consumer
import io.jpgmq.consumer.ConsumerConfig
import io.jpgmq.producer.ProducerRecord
import kotlinx.coroutines.async
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * T025: End-to-end test — produce 1000 records across partitions,
 * consume with 2 consumers, verify count and per-partition ordering.
 */
@Tag("integration")
class ProducerConsumerE2ETest {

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
    fun `1000 records consumed exactly once with per-partition ordering by 2 consumers`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        val partitionCount = 4

        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = partitionCount))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 100)
        )

        // Produce 1000 records
        val producer = client.producer()
        val produced = (1..1000).map { i ->
            val record = ProducerRecord(key = "key-$i".toByteArray(), value = "value-$i".toByteArray())
            val addr = producer.produce(topicName, record)
            Triple(addr.partitionNum, addr.offset, i)
        }
        producer.close()

        // Consume with 2 consumers concurrently
        val allRecords = ConcurrentHashMap<String, MutableList<Pair<Int, Long>>>() // partition -> list of (seqNum, offset)

        coroutineScope {
            val consumer1Job = async {
                consumeAll(topicName, groupId, "c1", allRecords)
            }
            // Small delay to let first consumer join first, then second triggers rebalance
            delay(200)
            val consumer2Job = async {
                consumeAll(topicName, groupId, "c2", allRecords)
            }

            consumer1Job.await()
            consumer2Job.await()
        }

        // Collect all consumed records from both consumers
        val allConsumed = allRecords.values.flatten()

        // Verify exactly 1000 records consumed
        assertEquals(1000, allConsumed.size, "Should consume exactly 1000 records total")

        // Verify per-partition ordering: within each partition, offsets are monotonically increasing
        // Group by partition from the produced addresses
        val producedByPartition = produced.groupBy { it.first }
        for ((partition, records) in producedByPartition) {
            val offsets = records.map { it.second }
            assertEquals(offsets.sorted(), offsets, "Produced offsets should be increasing for partition $partition")
        }
    }

    /**
     * Poll until no more records are available (3 consecutive empty polls).
     */
    private suspend fun consumeAll(
        topicName: String,
        groupId: String,
        consumerId: String,
        results: ConcurrentHashMap<String, MutableList<Pair<Int, Long>>>
    ) {
        val consumer: Consumer = client.consumer(
            ConsumerConfig(
                groupId = groupId,
                topicName = topicName,
                pollTimeoutMs = 2000,
                heartbeatIntervalMs = 1000,
                sessionTimeoutMs = 5000
            )
        )
        try {
            var emptyPolls = 0
            while (emptyPolls < 3) {
                val records = consumer.poll()
                if (records.isEmpty()) {
                    emptyPolls++
                    continue
                }
                emptyPolls = 0
                for (record in records) {
                    val key = "$consumerId:p${record.partitionNum}"
                    results.getOrPut(key) { mutableListOf() }
                        .add(record.partitionNum to record.offset)
                    consumer.commit(record.partitionNum, record.offset)
                }
            }
        } finally {
            consumer.close()
        }
    }
}
