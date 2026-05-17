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
import java.util.concurrent.atomic.AtomicInteger

/**
 * T027: Rebalance E2E test — start 3 consumers in a group with 6 partitions,
 * kill one consumer mid-consumption, verify remaining 2 consumers receive
 * all 6 partitions after rebalance.
 */
@Tag("integration")
class RebalanceE2ETest {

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
    fun `rebalance after consumer death redistributes all partitions to survivors`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        val partitionCount = 6

        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = partitionCount))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(
                groupId = groupId,
                topicName = topicName,
                initialOffset = InitialOffset.EARLIEST,
                rebalanceDelayMs = 200
            )
        )

        // Produce 60 records (10 per partition roughly)
        val producer = client.producer()
        repeat(60) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }
        producer.close()

        // Start 3 consumers. Use short heartbeat/session timeout so stale members
        // are detected quickly.
        val consumerConfig = ConsumerConfig(
            groupId = groupId,
            topicName = topicName,
            pollTimeoutMs = 1500,
            heartbeatIntervalMs = 500,
            sessionTimeoutMs = 2000
        )

        // Track which partitions each surviving consumer eventually sees
        val survivorPartitions = ConcurrentHashMap.newKeySet<Int>()
        val totalConsumed = AtomicInteger(0)

        coroutineScope {
            // Consumer 1 — will be killed after a few polls
            val consumer1Job = async {
                val consumer = client.consumer(consumerConfig)
                try {
                    // Poll a few times then close (simulating crash)
                    repeat(2) {
                        consumer.poll()
                        delay(200)
                    }
                } finally {
                    consumer.close() // death
                }
            }

            // Consumer 2 — survivor
            val consumer2Job = async {
                delay(100) // stagger joins
                val consumer = client.consumer(consumerConfig)
                try {
                    consumeUntilDone(consumer, survivorPartitions, totalConsumed)
                } finally {
                    consumer.close()
                }
            }

            // Consumer 3 — survivor
            val consumer3Job = async {
                delay(200)
                val consumer = client.consumer(consumerConfig)
                try {
                    consumeUntilDone(consumer, survivorPartitions, totalConsumed)
                } finally {
                    consumer.close()
                }
            }

            consumer1Job.await()
            // After consumer1 dies, wait for session timeout + rebalance
            delay(3000)
            consumer2Job.await()
            consumer3Job.await()
        }

        // After rebalance, the 2 survivors should collectively own all 6 partitions
        assertEquals(
            (0 until partitionCount).toSet(),
            survivorPartitions,
            "After rebalance, survivors must cover all $partitionCount partitions"
        )
    }

    private suspend fun consumeUntilDone(
        consumer: Consumer,
        partitions: MutableSet<Int>,
        totalConsumed: AtomicInteger
    ) {
        var emptyPolls = 0
        // Keep polling until we see 5 consecutive empty polls (indicating
        // all records consumed or no more data available)
        while (emptyPolls < 5) {
            val records = consumer.poll()
            if (records.isEmpty()) {
                emptyPolls++
                delay(500) // wait a bit between empty polls
                continue
            }
            emptyPolls = 0
            for (record in records) {
                partitions.add(record.partitionNum)
                totalConsumed.incrementAndGet()
                consumer.commit(record.partitionNum, record.offset)
            }
        }
    }
}
