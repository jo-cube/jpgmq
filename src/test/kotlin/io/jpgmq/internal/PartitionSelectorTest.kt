package io.jpgmq.internal

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class PartitionSelectorTest {

    @Test
    fun `deterministic - same key and count produces same partition`() {
        val selector = PartitionSelector(8)
        val key = "order-123".toByteArray()
        val first = selector.select(key)
        val second = selector.select(key)
        assertEquals(first, second)
    }

    @Test
    fun `deterministic across instances`() {
        val key = "test-key".toByteArray()
        val result1 = PartitionSelector(16).select(key)
        val result2 = PartitionSelector(16).select(key)
        assertEquals(result1, result2)
    }

    @Test
    fun `null key produces value in valid range`() {
        val selector = PartitionSelector(8)
        repeat(100) {
            val partition = selector.select(null)
            assertTrue(partition in 0 until 8, "partition=$partition should be in [0,8)")
        }
    }

    @Test
    fun `null key distribution is not always the same value`() {
        val selector = PartitionSelector(100)
        val results = (1..100).map { selector.select(null) }.toSet()
        // With 100 partitions and 100 random selections, we should get more than 1 distinct value
        assertTrue(results.size > 1, "Expected varied distribution, got: $results")
    }

    @Test
    fun `partitionCount 1 always returns 0`() {
        val selector = PartitionSelector(1)
        repeat(50) {
            assertEquals(0, selector.select("key-$it".toByteArray()))
        }
        repeat(50) {
            assertEquals(0, selector.select(null))
        }
    }

    @Test
    fun `partitionCount 0 throws at construction`() {
        assertThrows<IllegalArgumentException> { PartitionSelector(0) }
    }

    @Test
    fun `negative partition count throws`() {
        assertThrows<IllegalArgumentException> { PartitionSelector(-1) }
    }

    @Test
    fun `result is always non-negative`() {
        val selector = PartitionSelector(7)
        // Test many keys to exercise potential negative hash values
        repeat(1000) { i ->
            val key = "key-$i".toByteArray()
            val partition = selector.select(key)
            assertTrue(partition >= 0, "partition=$partition must be >= 0 for key-$i")
            assertTrue(partition < 7, "partition=$partition must be < 7 for key-$i")
        }
    }

    @Test
    fun `empty byte array is a valid key and is deterministic`() {
        val selector = PartitionSelector(4)
        val key = byteArrayOf()
        val first = selector.select(key)
        val second = selector.select(key)
        assertEquals(first, second)
        assertTrue(first in 0 until 4)
    }
}
