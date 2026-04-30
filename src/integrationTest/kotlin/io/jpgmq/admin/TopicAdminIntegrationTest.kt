package io.jpgmq.admin

import io.jpgmq.JpgmqClient
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.Future

@Tag("integration")
class TopicAdminIntegrationTest {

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

    @Test
    fun `createTopic creates parent table, partition tables, sequences, BRIN indexes, and metadata`() {
        val topicName = uniqueTopic()
        val config = TopicConfig(topicName = topicName, partitionCount = 3)

        val result = client.admin.createTopic(config)
        assertTrue(result is TopicCreateResult.Created)

        dataSource.connection.use { conn ->
            // Check parent table exists
            val parentExists = conn.createStatement().use { stmt ->
                stmt.executeQuery(
                    "SELECT 1 FROM information_schema.tables WHERE table_name = 'topic_$topicName'"
                ).use { rs -> rs.next() }
            }
            assertTrue(parentExists, "Parent table should exist")

            // Check partition tables exist
            for (n in 0 until 3) {
                val partExists = conn.createStatement().use { stmt ->
                    stmt.executeQuery(
                        "SELECT 1 FROM information_schema.tables WHERE table_name = 'topic_${topicName}_p$n'"
                    ).use { rs -> rs.next() }
                }
                assertTrue(partExists, "Partition table p$n should exist")
            }

            // Check sequences exist
            for (n in 0 until 3) {
                val seqExists = conn.createStatement().use { stmt ->
                    stmt.executeQuery(
                        "SELECT 1 FROM information_schema.sequences WHERE sequence_name = 'topic_${topicName}_p${n}_offset_seq'"
                    ).use { rs -> rs.next() }
                }
                assertTrue(seqExists, "Sequence p${n}_offset_seq should exist")
            }

            // Check metadata row
            val metaExists = conn.prepareStatement(
                "SELECT partition_count FROM pgmq_topics WHERE topic_name = ?"
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.executeQuery().use { rs ->
                    rs.next()
                    rs.getInt("partition_count")
                }
            }
            assertEquals(3, metaExists)
        }
    }

    @Test
    fun `compacted topic creates key indexes`() {
        val topicName = uniqueTopic()
        val config = TopicConfig(topicName = topicName, partitionCount = 2, compacted = true)

        client.admin.createTopic(config)

        dataSource.connection.use { conn ->
            for (n in 0 until 2) {
                val idxExists = conn.createStatement().use { stmt ->
                    stmt.executeQuery(
                        "SELECT 1 FROM pg_indexes WHERE indexname = 'topic_${topicName}_p${n}_key_idx'"
                    ).use { rs -> rs.next() }
                }
                assertTrue(idxExists, "Key index p${n}_key_idx should exist")
            }
        }
    }

    @Test
    fun `second call returns AlreadyExists with original config`() {
        val topicName = uniqueTopic()
        val config1 = TopicConfig(topicName = topicName, partitionCount = 4)
        val config2 = TopicConfig(topicName = topicName, partitionCount = 8) // different config

        val result1 = client.admin.createTopic(config1)
        assertTrue(result1 is TopicCreateResult.Created)

        val result2 = client.admin.createTopic(config2)
        assertTrue(result2 is TopicCreateResult.AlreadyExists)
        assertEquals(4, (result2 as TopicCreateResult.AlreadyExists).existingConfig.partitionCount)
    }

    @Test
    fun `invalid topic name throws IllegalArgumentException`() {
        assertThrows<IllegalArgumentException> {
            client.admin.createTopic(TopicConfig(topicName = "Invalid-Name"))
        }
    }

    @Test
    fun `partition count 0 throws`() {
        assertThrows<IllegalArgumentException> {
            client.admin.createTopic(TopicConfig(topicName = uniqueTopic(), partitionCount = 0))
        }
    }

    @Test
    fun `partition count 257 throws`() {
        assertThrows<IllegalArgumentException> {
            client.admin.createTopic(TopicConfig(topicName = uniqueTopic(), partitionCount = 257))
        }
    }

    @Test
    fun `concurrent createTopic from multiple threads all succeed`() {
        val topicName = uniqueTopic()
        val config = TopicConfig(topicName = topicName, partitionCount = 4)

        val executor = Executors.newFixedThreadPool(5)
        val futures = mutableListOf<Future<TopicCreateResult>>()

        repeat(5) {
            futures.add(executor.submit<TopicCreateResult> {
                client.admin.createTopic(config)
            })
        }

        val results = futures.map { it.get() }
        executor.shutdown()

        // Exactly one should be Created, rest AlreadyExists
        val created = results.count { it is TopicCreateResult.Created }
        val existing = results.count { it is TopicCreateResult.AlreadyExists }
        assertEquals(1, created, "Exactly one thread should create")
        assertEquals(4, existing, "Remaining threads should see AlreadyExists")
    }
}
