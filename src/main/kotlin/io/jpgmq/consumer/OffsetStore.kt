package io.jpgmq.consumer

import io.jpgmq.connection.ConnectionManager

/**
 * Reads and writes committed offsets for consumer groups.
 *
 * Uses POOLED connections (not pinned). Offset metadata is a lightweight
 * PK lookup — no session affinity needed.
 *
 * Invariants:
 *   - committed_offset is monotonically non-decreasing per (group, topic, partition).
 *   - Rows are pre-created by createConsumerGroup() with correct initial values.
 *   - Committing an offset <= current committed_offset is a no-op (not an error).
 *   - No row existing indicates a bug (group not properly created).
 *
 * Thread safety: All methods are safe for concurrent use (pooled connection per call).
 */
class OffsetStore(private val connectionManager: ConnectionManager) {

    /**
     * Returns the committed offset for the given group/topic/partition.
     *
     * @throws IllegalStateException if no offset row exists (group not created).
     */
    fun getCommitted(groupId: String, topicName: String, partitionNum: Int): Long {
        return connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                """SELECT committed_offset FROM pgmq_offsets
                   WHERE group_id = ? AND topic_name = ? AND partition_num = ?"""
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, topicName)
                stmt.setInt(3, partitionNum)
                stmt.executeQuery().use { rs ->
                    check(rs.next()) {
                        "No offset row for group=$groupId, topic=$topicName, partition=$partitionNum. " +
                            "Was the consumer group created?"
                    }
                    rs.getLong(1)
                }
            }
        }
    }

    /**
     * Commit offset for a single partition.
     *
     * If the provided offset is <= the current committed_offset, this is a
     * silent no-op. The UPDATE's WHERE clause enforces monotonicity.
     */
    fun commit(groupId: String, topicName: String, partitionNum: Int, offset: Long) {
        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                """UPDATE pgmq_offsets
                   SET committed_offset = ?
                   WHERE group_id = ? AND topic_name = ? AND partition_num = ?
                     AND committed_offset < ?"""
            ).use { stmt ->
                stmt.setLong(1, offset)
                stmt.setString(2, groupId)
                stmt.setString(3, topicName)
                stmt.setInt(4, partitionNum)
                stmt.setLong(5, offset)
                stmt.executeUpdate()
            }
        }
    }

    /**
     * Commit offsets for multiple partitions in a single transaction.
     *
     * All UPDATEs run within a single transaction (autoCommit=false).
     * On any failure, the transaction is rolled back and the exception propagates.
     */
    fun commitAll(groupId: String, topicName: String, offsets: Map<Int, Long>) {
        if (offsets.isEmpty()) return

        connectionManager.withPooledConnection { conn ->
            val prevAutoCommit = conn.autoCommit
            conn.autoCommit = false
            try {
                conn.prepareStatement(
                    """UPDATE pgmq_offsets
                       SET committed_offset = ?
                       WHERE group_id = ? AND topic_name = ? AND partition_num = ?
                         AND committed_offset < ?"""
                ).use { stmt ->
                    for ((partitionNum, offset) in offsets) {
                        stmt.setLong(1, offset)
                        stmt.setString(2, groupId)
                        stmt.setString(3, topicName)
                        stmt.setInt(4, partitionNum)
                        stmt.setLong(5, offset)
                        stmt.addBatch()
                    }
                    stmt.executeBatch()
                }
                conn.commit()
            } catch (e: Exception) {
                conn.rollback()
                throw e
            } finally {
                conn.autoCommit = prevAutoCommit
            }
        }
    }
}
