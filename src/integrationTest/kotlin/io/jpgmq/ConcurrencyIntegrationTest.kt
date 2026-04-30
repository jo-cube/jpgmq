package io.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import io.jpgmq.admin.TopicConfig
import io.jpgmq.admin.TopicCreateResult
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.Future

@Tag("integration")
class ConcurrencyIntegrationTest {

    private lateinit var dataSource: PGSimpleDataSource
    private val clients = mutableListOf<JpgmqClient>()

    @BeforeEach
    fun setUp() {
        dataSource = PGSimpleDataSource().apply {
            serverNames = arrayOf("localhost")
            portNumbers = intArrayOf(5433)
            databaseName = "jpgmq_test"
            user = "jpgmq"
            password = "jpgmq"
        }
    }

    @AfterEach
    fun tearDown() {
        clients.forEach { it.close() }
        clients.clear()
    }

    @Test
    fun `10 concurrent JpgmqClient builds all succeed`() {
        val executor = Executors.newFixedThreadPool(10)
        val futures = mutableListOf<Future<JpgmqClient>>()

        repeat(10) {
            futures.add(executor.submit<JpgmqClient> {
                JpgmqClient.Builder()
                    .dataSource(PGSimpleDataSource().apply {
                        serverNames = arrayOf("localhost")
                        portNumbers = intArrayOf(5433)
                        databaseName = "jpgmq_test"
                        user = "jpgmq"
                        password = "jpgmq"
                    })
                    .build()
            })
        }

        val results = futures.map { it.get() }
        executor.shutdown()

        assertEquals(10, results.size)
        results.forEach { assertNotNull(it.admin) }
        clients.addAll(results)
    }

    @Test
    fun `10 concurrent createTopic calls for same topic all succeed`() {
        val client = JpgmqClient.Builder().dataSource(dataSource).build()
        clients.add(client)

        val topicName = "conc_${UUID.randomUUID().toString().replace("-", "").take(12)}"
        val config = TopicConfig(topicName = topicName, partitionCount = 4)

        val executor = Executors.newFixedThreadPool(10)
        val futures = mutableListOf<Future<TopicCreateResult>>()

        repeat(10) {
            futures.add(executor.submit<TopicCreateResult> {
                client.admin.createTopic(config)
            })
        }

        val results = futures.map { it.get() }
        executor.shutdown()

        // All should succeed — exactly one Created, rest AlreadyExists
        val created = results.count { it is TopicCreateResult.Created }
        val existing = results.count { it is TopicCreateResult.AlreadyExists }
        assertEquals(1, created)
        assertEquals(9, existing)
    }
}
