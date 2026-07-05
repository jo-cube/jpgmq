package io.jpgmq.internal

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class NamingTest {

    // ─── validateTopicName ──────────────────────────────────────────────────

    @Test
    fun `valid simple name passes`() {
        assertDoesNotThrow { Naming.validateTopicName("orders") }
    }

    @Test
    fun `valid name with underscore passes`() {
        assertDoesNotThrow { Naming.validateTopicName("order_events") }
    }

    @Test
    fun `valid alphanumeric name passes`() {
        assertDoesNotThrow { Naming.validateTopicName("abc123") }
    }

    @Test
    fun `empty name throws`() {
        val ex = assertThrows<IllegalArgumentException> { Naming.validateTopicName("") }
        assertTrue(ex.message!!.contains("must not be empty"))
    }

    @Test
    fun `uppercase name throws`() {
        val ex = assertThrows<IllegalArgumentException> { Naming.validateTopicName("Orders") }
        assertTrue(ex.message!!.contains("[a-z0-9_]+"))
    }

    @Test
    fun `hyphen in name throws`() {
        assertThrows<IllegalArgumentException> { Naming.validateTopicName("order-events") }
    }

    @Test
    fun `dot in name throws`() {
        assertThrows<IllegalArgumentException> { Naming.validateTopicName("order.events") }
    }

    @Test
    fun `space in name throws`() {
        assertThrows<IllegalArgumentException> { Naming.validateTopicName("order events") }
    }

    @Test
    fun `topic name longer than max length throws`() {
        val name = "a".repeat(Naming.MAX_TOPIC_NAME_LENGTH + 1)
        assertThrows<IllegalArgumentException> { Naming.validateTopicName(name) }
    }

    @Test
    fun `max length topic name passes`() {
        val name = "a".repeat(Naming.MAX_TOPIC_NAME_LENGTH)
        assertDoesNotThrow { Naming.validateTopicName(name) }
    }

    @Test
    fun `topicTable generates correct name`() {
        assertEquals("topic_orders", Naming.topicTable("orders"))
    }

    @Test
    fun `partitionTable generates correct name`() {
        assertEquals("topic_orders_p0", Naming.partitionTable("orders", 0))
        assertEquals("topic_orders_p5", Naming.partitionTable("orders", 5))
    }

    @Test
    fun `offsetSequence generates correct name`() {
        assertEquals("topic_orders_p2_offset_seq", Naming.offsetSequence("orders", 2))
    }

    @Test
    fun `brinIndex generates correct name`() {
        assertEquals("topic_orders_p1_offset_brin", Naming.brinIndex("orders", 1))
    }

    @Test
    fun `keyIndex generates correct name`() {
        assertEquals("topic_orders_p3_key_idx", Naming.keyIndex("orders", 3))
    }
}
