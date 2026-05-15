# Contract: Consumer Interface

**Package**: `io.jpgmq.consumer`  
**Type**: Kotlin interface + data classes (public API)

## Consumer.kt

```kotlin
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
     * On pinned connection failure: transitions to JOINING state and triggers
     * rejoin on the next call. Advisory lock is auto-released by connection close.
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
```

## ConsumerConfig.kt

```kotlin
package io.jpgmq.consumer

/**
 * Configuration for a consumer instance.
 *
 * @property groupId Consumer group to join. Must already exist (via createConsumerGroup).
 * @property topicName Topic to consume. Must match the topic registered for the group.
 * @property pollTimeoutMs Maximum time poll() waits for records (ms). Default: 1000ms.
 * @property maxRecordsPerPartition Max records fetched per partition per poll. Default: 500.
 * @property heartbeatIntervalMs Interval between heartbeat UPDATEs (ms). Default: 3000ms.
 * @property sessionTimeoutMs Time without heartbeat before a member is declared stale. Default: 10000ms.
 *
 * @throws IllegalArgumentException if sessionTimeoutMs <= heartbeatIntervalMs.
 */
data class ConsumerConfig(
    val groupId: String,
    val topicName: String,
    val pollTimeoutMs: Long = 1_000,
    val maxRecordsPerPartition: Int = 500,
    val heartbeatIntervalMs: Long = 3_000,
    val sessionTimeoutMs: Long = 10_000
) {
    init {
        require(sessionTimeoutMs > heartbeatIntervalMs) {
            "sessionTimeoutMs ($sessionTimeoutMs) must be > heartbeatIntervalMs ($heartbeatIntervalMs)"
        }
        require(pollTimeoutMs > 0) { "pollTimeoutMs must be > 0" }
        require(maxRecordsPerPartition > 0) { "maxRecordsPerPartition must be > 0" }
        require(heartbeatIntervalMs > 0) { "heartbeatIntervalMs must be > 0" }
    }
}
```

## ConsumerRecord.kt

```kotlin
package io.jpgmq.consumer

import java.time.Instant

/**
 * A record consumed from a topic partition.
 *
 * Headers are sanitized: keys starting with "_otel_" are stripped before
 * exposure to application code. OTel trace context is extracted internally
 * by PartitionFetcher for span creation.
 *
 * @property topicName Topic the record belongs to.
 * @property partitionNum Partition index within the topic.
 * @property offset Monotonically increasing offset (may have gaps from rollbacks).
 * @property key Message key (null if producer sent without key).
 * @property value Message payload (null = tombstone on compacted topics).
 * @property headers User-defined metadata (no _otel_ prefix keys).
 * @property producedAt Server-side timestamp when the record was produced.
 */
data class ConsumerRecord(
    val topicName: String,
    val partitionNum: Int,
    val offset: Long,
    val key: ByteArray?,
    val value: ByteArray?,
    val headers: Map<String, String>,
    val producedAt: Instant
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ConsumerRecord) return false
        return topicName == other.topicName &&
               partitionNum == other.partitionNum &&
               offset == other.offset &&
               key.contentEquals(other.key) &&
               value.contentEquals(other.value) &&
               headers == other.headers &&
               producedAt == other.producedAt
    }

    override fun hashCode(): Int {
        var result = topicName.hashCode()
        result = 31 * result + partitionNum
        result = 31 * result + offset.hashCode()
        result = 31 * result + (key?.contentHashCode() ?: 0)
        result = 31 * result + (value?.contentHashCode() ?: 0)
        result = 31 * result + headers.hashCode()
        result = 31 * result + producedAt.hashCode()
        return result
    }
}
```
