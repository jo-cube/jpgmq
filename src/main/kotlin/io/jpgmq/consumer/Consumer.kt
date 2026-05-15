package io.jpgmq.consumer

/**
 * Consumes records from a jpgmq topic within a consumer group.
 *
 * Thread safety: poll() and commit() are safe to call from any coroutine.
 * However, a single Consumer instance should typically be used from a single
 * coroutine loop (poll-process-commit pattern).
 *
 * Lifecycle: Obtained via JpgmqClient.consumer(config). On creation, the consumer
 * joins the group, triggers rebalance, and acquires partition advisory locks.
 * close() gracefully leaves the group and triggers a final rebalance.
 *
 * Partition ownership: Each assigned partition is backed by a pinned connection
 * holding a session-scoped advisory lock. These connections are NOT returned to
 * the pool and are closed on revocation or leave.
 *
 * Concurrency model: A background heartbeat coroutine runs within the provided
 * CoroutineScope. The caller controls the scope lifecycle.
 */
interface Consumer : AutoCloseable {

    /**
     * Poll for records across all assigned partitions.
     *
     * Blocks (suspends) until at least one record is available, or
     * pollTimeoutMs (from ConsumerConfig) elapses.
     *
     * Returns empty list if:
     *   - Status is JOINING (rebalance in progress)
     *   - No records available within timeout
     *   - No partitions currently assigned
     *
     * Records are bounded by the safe watermark — never reads past
     * MIN(inflight offsets) - 1 to avoid exposing uncommitted producer writes.
     *
     * @return List of ConsumerRecords, ordered by offset within each partition.
     *         Partitions may be interleaved.
     */
    suspend fun poll(): List<ConsumerRecord>

    /**
     * Commit the given offset as the last processed offset for a partition.
     *
     * Semantics: "I have processed all records up to and including this offset."
     * The next poll() for this partition will return records with offset > committed.
     *
     * Monotonicity: Committing an offset <= the current committed offset is a
     * silent no-op (not an error). Committed offsets only move forward.
     *
     * Uses a pooled connection (not the pinned partition connection).
     *
     * @param partitionNum The partition to commit for. Must be currently assigned.
     * @param offset The offset to commit (typically the last record's offset from poll).
     *
     * @throws IllegalArgumentException if partitionNum is not currently assigned.
     */
    suspend fun commit(partitionNum: Int, offset: Long)

    /**
     * Commit offsets for multiple partitions atomically (single transaction).
     *
     * All updates succeed or fail together. Same monotonicity guarantee as
     * single commit() — entries where new offset <= current are no-ops within
     * the transaction.
     *
     * @param offsets Map of partitionNum to offset. All partitions must be assigned.
     *
     * @throws IllegalArgumentException if any partitionNum is not currently assigned.
     */
    suspend fun commitAll(offsets: Map<Int, Long>)

    /**
     * Returns current lag per assigned partition.
     *
     * Lag = safeWatermark - committed_offset for each partition.
     * A lag of 0 means the consumer is fully caught up (to the watermark boundary).
     *
     * @return Map of partitionNum to lag (in record count).
     */
    suspend fun lag(): Map<Int, Long>

    /**
     * Returns the set of currently assigned partitions.
     *
     * This reflects the latest known assignment. During rebalance transitions,
     * this may briefly be stale (reads are @Volatile but not locked).
     */
    fun assignedPartitions(): Set<Int>
}
