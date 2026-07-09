package io.jpgmq.admin

import io.jpgmq.IntegrationTestBase
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.util.concurrent.Executors
import java.util.concurrent.Future

@Tag("integration")
class TopicAdminConsumerGroupIntegrationTest : IntegrationTestBase() {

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

    @Test
    fun `concurrent createConsumerGroup calls create complete offsets once`() {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 4))

        val groupId = uniqueGroup()
        val config = ConsumerGroupConfig(groupId = groupId, topicName = topicName)
        val executor = Executors.newFixedThreadPool(5)
        val futures = mutableListOf<Future<ConsumerGroupCreateResult>>()

        repeat(5) {
            futures.add(executor.submit<ConsumerGroupCreateResult> {
                client.admin.createConsumerGroup(config)
            })
        }

        val results = futures.map { it.get() }
        executor.shutdown()

        assertEquals(1, results.count { it is ConsumerGroupCreateResult.Created })
        assertEquals(4, results.count { it is ConsumerGroupCreateResult.AlreadyExists })

        dataSource.connection.use { conn ->
            conn.prepareStatement(
                "SELECT COUNT(*) FROM pgmq_offsets WHERE group_id = ? AND topic_name = ?"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, topicName)
                stmt.executeQuery().use { rs ->
                    rs.next()
                    assertEquals(4, rs.getInt(1), "Consumer group must have one offset row per partition")
                }
            }
        }
    }
}
