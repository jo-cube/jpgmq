package io.jpgmq.internal

import java.sql.Connection
import java.security.MessageDigest

object AdvisoryLockClass {
    const val TOPIC_DDL = 1
    const val PARTITION_CONSUMER = 2
    const val REBALANCE = 3
    const val RETENTION = 4
}

object AdvisoryLocks {

    fun topicDdlKey(topicName: String): Long = stableKey("topic-ddl:$topicName")

    fun partitionKey(groupId: String, topicName: String, partitionNum: Int): Long =
        stableKey("partition:$groupId:$topicName:$partitionNum")

    fun rebalanceKey(groupId: String, topicName: String): Long =
        stableKey("rebalance:$groupId:$topicName")

    fun retentionKey(topicName: String, partitionNum: Int): Long =
        stableKey("retention:$topicName:$partitionNum")

    fun lockId(cls: Int, key: Long): Long =
        ((cls.toLong() and 0x7fL) shl 56) or (key and 0x00ff_ffff_ffff_ffffL)

    private fun stableKey(input: String): Long {
        val bytes = MessageDigest.getInstance("SHA-256").digest(input.toByteArray(Charsets.UTF_8))
        var value = 0L
        for (i in 0 until 8) {
            value = (value shl 8) or (bytes[i].toLong() and 0xffL)
        }
        return value and 0x00ff_ffff_ffff_ffffL
    }
}

fun Connection.advisoryLock(cls: Int, key: Long) {
    prepareStatement("SELECT pg_advisory_lock(?)").use { stmt ->
        stmt.setLong(1, AdvisoryLocks.lockId(cls, key))
        stmt.executeQuery().close()
    }
}

fun Connection.tryAdvisoryLock(cls: Int, key: Long): Boolean {
    prepareStatement("SELECT pg_try_advisory_lock(?)").use { stmt ->
        stmt.setLong(1, AdvisoryLocks.lockId(cls, key))
        stmt.executeQuery().use { rs ->
            rs.next()
            return rs.getBoolean(1)
        }
    }
}

fun Connection.releaseAdvisoryLock(cls: Int, key: Long) {
    prepareStatement("SELECT pg_advisory_unlock(?)").use { stmt ->
        stmt.setLong(1, AdvisoryLocks.lockId(cls, key))
        stmt.executeQuery().close()
    }
}
