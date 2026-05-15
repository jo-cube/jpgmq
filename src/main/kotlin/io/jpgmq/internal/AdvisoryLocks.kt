package io.jpgmq.internal

import java.sql.Connection

/** Lock class constants for two-argument advisory lock functions. */
object AdvisoryLockClass {
    const val TOPIC_DDL = 1
    const val PARTITION_CONSUMER = 2
    const val REBALANCE = 3
    const val RETENTION = 4
}

/** Key generation for advisory locks. */
object AdvisoryLocks {

    /** Key for topic DDL lock: hash of topic name. */
    fun topicDdlKey(topicName: String): Int = topicName.hashCode()

    /** Key for partition consumer lock: combined group + topic + partition hash. */
    fun partitionKey(groupId: String, topicName: String, partitionNum: Int): Int =
        ("$groupId:$topicName:$partitionNum").hashCode()

    /** Key for rebalance lock: hash of group + topic. */
    fun rebalanceKey(groupId: String, topicName: String): Int =
        (groupId + topicName).hashCode()

    /** Key for retention lock: hash of topic + partition (global, not group-scoped). */
    fun retentionKey(topicName: String, partitionNum: Int): Int =
        ("retention:$topicName:$partitionNum").hashCode()
}

/** Extension: Acquire blocking advisory lock (waits). */
fun Connection.advisoryLock(cls: Int, key: Int) {
    prepareStatement("SELECT pg_advisory_lock(?, ?)").use { stmt ->
        stmt.setInt(1, cls)
        stmt.setInt(2, key)
        stmt.executeQuery().close()
    }
}

/** Extension: Try non-blocking advisory lock (returns immediately). */
fun Connection.tryAdvisoryLock(cls: Int, key: Int): Boolean {
    prepareStatement("SELECT pg_try_advisory_lock(?, ?)").use { stmt ->
        stmt.setInt(1, cls)
        stmt.setInt(2, key)
        stmt.executeQuery().use { rs ->
            rs.next()
            return rs.getBoolean(1)
        }
    }
}

/** Extension: Release advisory lock. */
fun Connection.releaseAdvisoryLock(cls: Int, key: Int) {
    prepareStatement("SELECT pg_advisory_unlock(?, ?)").use { stmt ->
        stmt.setInt(1, cls)
        stmt.setInt(2, key)
        stmt.executeQuery().close()
    }
}
