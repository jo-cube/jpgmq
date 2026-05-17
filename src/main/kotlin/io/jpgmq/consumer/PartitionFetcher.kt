package io.jpgmq.consumer

import io.jpgmq.internal.HeaderCodec
import io.jpgmq.internal.Naming
import io.jpgmq.otel.Instrumentation
import io.jpgmq.watermark.WatermarkTracker
import java.sql.Connection

/**
 * Fetches records from a single partition using a pinned connection.
 *
 * The pinned connection holds the partition's advisory lock (class=2).
 * This ensures exclusive read access — only one consumer per group owns
 * each partition at any time.
 *
 * Hot path: Uses raw JDBC (no JDBI, no ORM) for minimal overhead.
 *
 * Lifecycle:
 *   - Created when a partition is assigned to this consumer (after rebalance).
 *   - Destroyed when the partition is revoked (rebalance or leave).
 *   - The pinned connection is closed on destruction, which auto-releases
 *     the session-scoped advisory lock.
 *
 * Read boundaries:
 *   - Lower bound: committed_offset (from OffsetStore — reads records with offset > committed)
 *   - Upper bound: safeWatermark (from WatermarkTracker — never reads past inflight markers)
 */
class PartitionFetcher(
    internal val pinnedConn: Connection,
    private val topicName: String,
    private val partitionNum: Int,
    private val watermarkTracker: WatermarkTracker,
    private val offsetStore: OffsetStore,
    private val instrumentation: Instrumentation,
    private val groupId: String
) {
    private val tableName = Naming.partitionTable(topicName, partitionNum)

    /**
     * Fetch up to maxRecords from this partition.
     *
     * Returns empty list if safeWatermark <= committed_offset (no new safe records).
     *
     * @throws java.sql.SQLException if the pinned connection is closed/failed.
     */
    fun fetch(maxRecords: Int): List<ConsumerRecord> {
        val committed = offsetStore.getCommitted(groupId, topicName, partitionNum)
        val watermark = watermarkTracker.safeWatermark(pinnedConn, topicName, partitionNum)

        if (watermark <= committed) {
            instrumentation.recordConsumerLag(groupId, topicName, partitionNum, 0)
            return emptyList()
        }

        val records = mutableListOf<ConsumerRecord>()
        val fetchStartNanos = System.nanoTime()

        pinnedConn.prepareStatement(
            """SELECT "offset", key, value, headers, produced_at
               FROM "$tableName"
               WHERE "offset" > ? AND "offset" <= ?
               ORDER BY "offset"
               LIMIT ?"""
        ).use { stmt ->
            stmt.setLong(1, committed)
            stmt.setLong(2, watermark)
            stmt.setInt(3, maxRecords)
            stmt.executeQuery().use { rs ->
                while (rs.next()) {
                    val offset = rs.getLong(1)
                    val key = rs.getBytes(2)
                    val value = rs.getBytes(3)
                    val rawHeaders = HeaderCodec.fromJson(rs.getString(4))
                    val producedAt = rs.getTimestamp(5).toInstant()

                    // Extract producer's OTel context and create child consumer span
                    val parentContext = instrumentation.extractTraceContext(rawHeaders)
                    val consumeSpan = instrumentation.startConsumeSpan(
                        parentContext, topicName, partitionNum, offset, groupId
                    )
                    consumeSpan.end()

                    // Strip _otel_ prefix headers before exposing to application
                    val userHeaders = rawHeaders.filterKeys { !it.startsWith("_otel_") }

                    records.add(
                        ConsumerRecord(
                            topicName = topicName,
                            partitionNum = partitionNum,
                            offset = offset,
                            key = key,
                            value = value,
                            headers = userHeaders,
                            producedAt = producedAt
                        )
                    )
                }
            }
        }

        // Report lag: watermark - highest consumed offset (or committed if nothing fetched)
        val lag = watermark - (records.lastOrNull()?.offset ?: committed)
        instrumentation.recordConsumerLag(groupId, topicName, partitionNum, lag)

        // Record per-partition fetch latency
        val fetchDurationMs = (System.nanoTime() - fetchStartNanos) / 1_000_000.0
        instrumentation.recordPollLatency(fetchDurationMs, topicName, groupId, partitionNum)

        return records
    }

    /**
     * Close the fetcher and release the pinned connection.
     * Closing the connection auto-releases the session-scoped advisory lock.
     */
    fun close() {
        try {
            if (!pinnedConn.isClosed) pinnedConn.close()
        } catch (_: Exception) {
            // Best effort — connection may already be broken
        }
    }
}
