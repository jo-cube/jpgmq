package io.jpgmq.watermark

import io.jpgmq.connection.ConnectionManager
import io.jpgmq.internal.Naming
import java.sql.Connection

/**
 * Computes the highest offset safe to read (watermark) for a partition.
 *
 * The watermark is the boundary between "safe to read" and "potentially
 * uncommitted" offsets. Consumers must never read past this value.
 *
 * Algorithm:
 *   - If inflight offsets exist for (topic, partition):
 *     watermark = MIN(inflight.offset) - 1
 *   - If no inflight offsets exist:
 *     watermark = latest sequence value, accounting for PostgreSQL is_called state
 *
 * Edge cases:
 *   - Empty partition (never produced to): returns sequence initial value - 1
 *   - Stale inflight (crashed producer): blocks reads until GC (30s+ worst case ~90s)
 *   - Concurrent producers: each registers independent inflight markers;
 *     watermark reflects the lowest uncommitted offset across all producers
 *
 * Thread safety: Safe to call from any thread/coroutine.
 */
class WatermarkTracker(private val connectionManager: ConnectionManager) {

    /**
     * Compute the safe watermark for a specific partition.
     *
     * @param conn The JDBC connection to execute the query on.
     *             In production: consumer's pinned connection.
     *             In tests: any valid connection.
     * @param topicName The topic to query.
     * @param partitionNum The partition within the topic.
     * @return The highest offset safe to read (inclusive). Consumers should
     *         query records with offset > committed_offset AND offset <= watermark.
     */
    fun safeWatermark(conn: Connection, topicName: String, partitionNum: Int): Long {
        val seqName = Naming.offsetSequence(topicName, partitionNum)

        conn.prepareStatement(
            """SELECT COALESCE(
                 (SELECT MIN("offset") - 1 FROM pgmq_inflight_offsets
                  WHERE topic_name = ? AND partition_num = ?),
                 (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END FROM "$seqName")
               )"""
        ).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            stmt.executeQuery().use { rs ->
                rs.next()
                return rs.getLong(1)
            }
        }
    }
}
