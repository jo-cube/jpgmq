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

@Tag("integration")
class TopicAdminConsumerGroupIntegrationTest {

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
    fun `EARLIEST sets committed_offset to -1 for all partitions`() {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 3))

        val groupId = uniqueGroup()
        val result = client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST)
        )
        assertTrue(result is ConsumerGroupCreateResult.Created)

        // Verify offsets
        dataSource.connection.use { conn ->
            for (n in 0 until 3) {
                val offset = conn.prepareStatement(
                    "SELECT committed_offset FROM pgmq_offsets WHERE group_id = ? AND topic_name = ? AND partition_num = ?"
                ).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.setString(2, topicName)
                    stmt.setInt(3, n)
                    stmt.executeQuery().use { rs ->
                        rs.next()
                        rs.getLong("committed_offset")
                    }
                }
                assertEquals(-1L, offset, "Partition $n offset should be -1 for EARLIEST")
            }
        }
    }

    @Test
    fun `LATEST on unused sequence sets committed_offset to 0`() {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 2))

        val groupId = uniqueGroup()
        val result = client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.LATEST)
        )
        assertTrue(result is ConsumerGroupCreateResult.Created)

        // Unused sequence: last_value=1, is_called=false → committed_offset = 1-1 = 0
        dataSource.connection.use { conn ->
            for (n in 0 until 2) {
                val offset = conn.prepareStatement(
                    "SELECT committed_offset FROM pgmq_offsets WHERE group_id = ? AND topic_name = ? AND partition_num = ?"
                ).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.setString(2, topicName)
                    stmt.setInt(3, n)
                    stmt.executeQuery().use { rs ->
                        rs.next()
                        rs.getLong("committed_offset")
                    }
                }
                assertEquals(0L, offset, "Partition $n offset should be 0 for LATEST on unused seq")
            }
        }
    }

    @Test
    fun `LATEST on used sequence sets committed_offset to last_value`() {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Advance sequence by calling nextval
        dataSource.connection.use { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT nextval('topic_${topicName}_p0_offset_seq')").use { rs ->
                    rs.next() // now last_value=1, is_called=true
                }
            }
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT nextval('topic_${topicName}_p0_offset_seq')").use { rs ->
                    rs.next() // now last_value=2, is_called=true
                }
            }
        }

        val groupId = uniqueGroup()
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.LATEST)
        )

        dataSource.connection.use { conn ->
            val offset = conn.prepareStatement(
                "SELECT committed_offset FROM pgmq_offsets WHERE group_id = ? AND topic_name = ? AND partition_num = 0"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, topicName)
                stmt.executeQuery().use { rs ->
                    rs.next()
                    rs.getLong("committed_offset")
                }
            }
            assertEquals(2L, offset, "Offset should equal last_value when is_called=true")
        }
    }

    @Test
    fun `missing topic throws IllegalStateException`() {
        val ex = assertThrows<IllegalStateException> {
            client.admin.createConsumerGroup(
                ConsumerGroupConfig(groupId = uniqueGroup(), topicName = "nonexistent_topic_xyz")
            )
        }
        assertTrue(ex.message!!.contains("does not exist"))
    }

    @Test
    fun `duplicate group returns AlreadyExists`() {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 2))

        val groupId = uniqueGroup()
        val config = ConsumerGroupConfig(groupId = groupId, topicName = topicName)

        val result1 = client.admin.createConsumerGroup(config)
        assertTrue(result1 is ConsumerGroupCreateResult.Created)

        val result2 = client.admin.createConsumerGroup(config)
        assertTrue(result2 is ConsumerGroupCreateResult.AlreadyExists)
        assertEquals(groupId, (result2 as ConsumerGroupCreateResult.AlreadyExists).existingConfig.groupId)
    }
}
