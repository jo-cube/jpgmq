package io.jpgmq.consumer

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class ConsumerConfigTest {

    @Test
    fun `valid config with defaults`() {
        val config = ConsumerConfig(groupId = "g1", topicName = "orders")
        assertEquals("g1", config.groupId)
        assertEquals("orders", config.topicName)
        assertEquals(1_000L, config.pollTimeoutMs)
        assertEquals(500, config.maxRecordsPerPartition)
        assertEquals(3_000L, config.heartbeatIntervalMs)
        assertEquals(10_000L, config.sessionTimeoutMs)
    }

    @Test
    fun `valid config with custom values`() {
        val config = ConsumerConfig(
            groupId = "my-group",
            topicName = "events",
            pollTimeoutMs = 5_000,
            maxRecordsPerPartition = 100,
            heartbeatIntervalMs = 1_000,
            sessionTimeoutMs = 5_000
        )
        assertEquals(5_000L, config.pollTimeoutMs)
        assertEquals(100, config.maxRecordsPerPartition)
    }

    @Test
    fun `blank groupId throws`() {
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "", topicName = "orders")
        }
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "   ", topicName = "orders")
        }
    }

    @Test
    fun `blank topicName throws`() {
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "g1", topicName = "")
        }
    }

    @Test
    fun `pollTimeoutMs must be positive`() {
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "g1", topicName = "t", pollTimeoutMs = 0)
        }
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "g1", topicName = "t", pollTimeoutMs = -1)
        }
    }

    @Test
    fun `maxRecordsPerPartition must be positive`() {
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "g1", topicName = "t", maxRecordsPerPartition = 0)
        }
    }

    @Test
    fun `heartbeatIntervalMs must be positive`() {
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(groupId = "g1", topicName = "t", heartbeatIntervalMs = 0)
        }
    }

    @Test
    fun `sessionTimeoutMs must be greater than heartbeatIntervalMs`() {
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(
                groupId = "g1",
                topicName = "t",
                heartbeatIntervalMs = 5_000,
                sessionTimeoutMs = 5_000 // equal — not allowed
            )
        }
        assertThrows<IllegalArgumentException> {
            ConsumerConfig(
                groupId = "g1",
                topicName = "t",
                heartbeatIntervalMs = 5_000,
                sessionTimeoutMs = 3_000 // less — not allowed
            )
        }
    }

    @Test
    fun `sessionTimeoutMs just above heartbeatIntervalMs is valid`() {
        val config = ConsumerConfig(
            groupId = "g1",
            topicName = "t",
            heartbeatIntervalMs = 5_000,
            sessionTimeoutMs = 5_001
        )
        assertEquals(5_001L, config.sessionTimeoutMs)
    }

    @Test
    fun `data class equality`() {
        val c1 = ConsumerConfig(groupId = "g1", topicName = "t")
        val c2 = ConsumerConfig(groupId = "g1", topicName = "t")
        assertEquals(c1, c2)
        assertEquals(c1.hashCode(), c2.hashCode())
    }

    @Test
    fun `data class inequality on different groupId`() {
        val c1 = ConsumerConfig(groupId = "g1", topicName = "t")
        val c2 = ConsumerConfig(groupId = "g2", topicName = "t")
        assertNotEquals(c1, c2)
    }
}
