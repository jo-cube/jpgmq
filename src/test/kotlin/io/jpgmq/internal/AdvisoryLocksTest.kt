package io.jpgmq.internal

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class AdvisoryLocksTest {

    // ─── Key Generation Determinism ─────────────────────────────────────────

    @Test
    fun `topicDdlKey is deterministic for same topic`() {
        val key1 = AdvisoryLocks.topicDdlKey("orders")
        val key2 = AdvisoryLocks.topicDdlKey("orders")
        assertEquals(key1, key2)
    }

    @Test
    fun `different topics produce different keys`() {
        val key1 = AdvisoryLocks.topicDdlKey("orders")
        val key2 = AdvisoryLocks.topicDdlKey("events")
        assertNotEquals(key1, key2)
    }

    @Test
    fun `partitionKey is deterministic`() {
        val key1 = AdvisoryLocks.partitionKey("group1", "orders", 3)
        val key2 = AdvisoryLocks.partitionKey("group1", "orders", 3)
        assertEquals(key1, key2)
    }

    @Test
    fun `partitionKey differs for different partitions`() {
        val key1 = AdvisoryLocks.partitionKey("group1", "orders", 0)
        val key2 = AdvisoryLocks.partitionKey("group1", "orders", 1)
        assertNotEquals(key1, key2)
    }

    @Test
    fun `partitionKey differs for different groups`() {
        val key1 = AdvisoryLocks.partitionKey("group1", "orders", 0)
        val key2 = AdvisoryLocks.partitionKey("group2", "orders", 0)
        assertNotEquals(key1, key2)
    }

    @Test
    fun `rebalanceKey is deterministic`() {
        val key1 = AdvisoryLocks.rebalanceKey("group1", "orders")
        val key2 = AdvisoryLocks.rebalanceKey("group1", "orders")
        assertEquals(key1, key2)
    }

    @Test
    fun `rebalanceKey differs for different groups`() {
        val key1 = AdvisoryLocks.rebalanceKey("group1", "orders")
        val key2 = AdvisoryLocks.rebalanceKey("group2", "orders")
        assertNotEquals(key1, key2)
    }

    @Test
    fun `retentionKey is deterministic`() {
        val key1 = AdvisoryLocks.retentionKey("orders", 5)
        val key2 = AdvisoryLocks.retentionKey("orders", 5)
        assertEquals(key1, key2)
    }

    @Test
    fun `retentionKey differs from partitionKey`() {
        val retKey = AdvisoryLocks.retentionKey("orders", 5)
        val partKey = AdvisoryLocks.partitionKey("group1", "orders", 5)
        assertNotEquals(retKey, partKey)
    }

    @Test
    fun `lockId namespaces stable keys by lock class`() {
        val key = AdvisoryLocks.topicDdlKey("orders")
        val topicLock = AdvisoryLocks.lockId(AdvisoryLockClass.TOPIC_DDL, key)
        val rebalanceLock = AdvisoryLocks.lockId(AdvisoryLockClass.REBALANCE, key)
        assertNotEquals(topicLock, rebalanceLock)
    }

    @Test
    fun `all class constants are distinct`() {
        val classes = setOf(
            AdvisoryLockClass.TOPIC_DDL,
            AdvisoryLockClass.PARTITION_CONSUMER,
            AdvisoryLockClass.REBALANCE,
            AdvisoryLockClass.RETENTION
        )
        assertEquals(4, classes.size, "All lock class constants must be distinct")
    }

    @Test
    fun `class constants have expected values`() {
        assertEquals(1, AdvisoryLockClass.TOPIC_DDL)
        assertEquals(2, AdvisoryLockClass.PARTITION_CONSUMER)
        assertEquals(3, AdvisoryLockClass.REBALANCE)
        assertEquals(4, AdvisoryLockClass.RETENTION)
    }
}
