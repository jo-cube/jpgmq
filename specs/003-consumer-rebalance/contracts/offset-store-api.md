# Contract: OffsetStore & PartitionFetcher

**Package**: `io.jpgmq.consumer`  
**Type**: Kotlin classes (internal consumer components)

## OffsetStore.kt

```kotlin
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
 *
 * @param connectionManager For obtaining pooled connections.
 */
class OffsetStore(private val connectionManager: ConnectionManager) {

    /**
     * Returns the committed offset for the given group/topic/partition.
     *
     * This value was initialized at group creation time:
     *   - 'latest' groups: last_value of the partition sequence at creation time
     *   - 'earliest' groups: -1 (so first poll starts from offset 0)
     *
     * @param groupId Consumer group ID.
     * @param topicName Topic name.
     * @param partitionNum Partition index.
     * @return The current committed offset.
     *
     * @throws IllegalStateException if no offset row exists (group not created).
     */
    fun getCommitted(groupId: String, topicName: String, partitionNum: Int): Long

    /**
     * Commit offset for a single partition.
     *
     * If the provided offset is <= the current committed_offset, this is a
     * silent no-op. The UPDATE's WHERE clause enforces monotonicity:
     *   AND committed_offset <= ?
     *
     * @param groupId Consumer group ID.
     * @param topicName Topic name.
     * @param partitionNum Partition index.
     * @param offset The offset to commit (typically last record's offset from poll).
     */
    fun commit(groupId: String, topicName: String, partitionNum: Int, offset: Long)

    /**
     * Commit offsets for multiple partitions in a single transaction.
     *
     * All UPDATEs run within a single transaction (autoCommit=false).
     * On any failure, the transaction is rolled back and the exception propagates.
     *
     * Same monotonicity guarantee per partition — entries where new offset <= current
     * result in 0-row UPDATE (no-op within the batch).
     *
     * @param groupId Consumer group ID.
     * @param topicName Topic name.
     * @param offsets Map of partitionNum to offset. All partitions should exist in pgmq_offsets.
     *
     * @throws java.sql.SQLException on database errors (entire batch rolls back).
     */
    fun commitAll(groupId: String, topicName: String, offsets: Map<Int, Long>)
}
```

## PartitionFetcher.kt

```kotlin
package io.jpgmq.consumer

import io.jpgmq.watermark.WatermarkTracker
import io.jpgmq.otel.Instrumentation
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
 *
 * OTel integration:
 *   - Calls instrumentation.extractTraceContext() for each fetched record.
 *   - Strips _otel_ prefix headers before constructing ConsumerRecord.
 *   - Reports consumer lag after each fetch.
 *
 * @param pinnedConn The dedicated connection holding the partition advisory lock.
 * @param topicName Topic being consumed.
 * @param partitionNum Partition this fetcher is responsible for.
 * @param watermarkTracker For computing safe read boundary.
 * @param offsetStore For reading the committed offset.
 * @param instrumentation For OTel trace context extraction and lag reporting.
 * @param groupId Consumer group (for offset lookups and lag metrics).
 */
class PartitionFetcher(
    private val pinnedConn: Connection,
    private val topicName: String,
    private val partitionNum: Int,
    private val watermarkTracker: WatermarkTracker,
    private val offsetStore: OffsetStore,
    private val instrumentation: Instrumentation,
    private val groupId: String
) {
    /**
     * Fetch up to maxRecords from this partition.
     *
     * Query (raw JDBC on pinnedConn):
     *   SELECT partition_num, offset, key, value, headers, produced_at
     *   FROM topic_{name}_p{N}
     *   WHERE offset > ? (committed_offset)
     *     AND offset <= ? (safeWatermark)
     *   ORDER BY offset
     *   LIMIT ? (maxRecords)
     *
     * Returns empty list if:
     *   - safeWatermark <= committed_offset (no new safe records)
     *   - Partition has no records in the readable range
     *
     * Side effects:
     *   - Calls instrumentation.extractTraceContext(headers) per record
     *   - Calls instrumentation.recordConsumerLag(groupId, topicName, partitionNum, lag)
     *
     * @param maxRecords Maximum records to return.
     * @return Ordered list of ConsumerRecords (by offset ascending).
     *
     * @throws java.sql.SQLException if the pinned connection is closed/failed.
     *         Caller (ConsumerImpl) catches this and triggers rejoin.
     */
    fun fetch(maxRecords: Int): List<ConsumerRecord>

    /**
     * Close the fetcher and release the pinned connection.
     *
     * Closing the connection auto-releases the session-scoped advisory lock.
     * After close(), fetch() will throw.
     */
    fun close()
}
```

## Instrumentation Extensions (additions to existing)

```kotlin
package io.jpgmq.otel

// --- New metrics for Phase 3 (added to existing Instrumentation class) ---

/**
 * Record consumer lag for a partition.
 * Emitted after each successful fetch.
 *
 * @param groupId Consumer group.
 * @param topicName Topic name.
 * @param partitionNum Partition index.
 * @param lag Number of records between current position and watermark.
 */
fun recordConsumerLag(groupId: String, topicName: String, partitionNum: Int, lag: Long)

/**
 * Record poll() latency including timeout waiting.
 *
 * @param durationMs Total time spent in poll() (includes sleep between attempts).
 */
fun recordPollLatency(durationMs: Double)

/**
 * Increment the rebalance counter.
 * Called once per rebalance round executed by this consumer.
 */
fun recordRebalance()
```

## JpgmqClient Changes

```kotlin
package io.jpgmq

import io.jpgmq.consumer.Consumer
import io.jpgmq.consumer.ConsumerConfig
import kotlinx.coroutines.CoroutineScope

// --- Additions to existing JpgmqClient ---

class JpgmqClient private constructor(
    // ... existing params ...
    private val scope: CoroutineScope  // NEW: default = CoroutineScope(SupervisorJob() + Dispatchers.IO)
) : AutoCloseable {

    /**
     * Create a consumer for the specified group and topic.
     *
     * On creation:
     *   1. Validates group exists in pgmq_consumer_groups
     *   2. Validates config.topicName matches the group's registered topic
     *   3. Joins the group (INSERT membership, wait delay, rebalance)
     *   4. Acquires partition advisory locks on pinned connections
     *   5. Starts heartbeat background coroutine
     *
     * The consumer is ready to poll() immediately after this returns.
     *
     * @param config Consumer configuration (group, topic, timeouts).
     * @return A Consumer instance that is joined and has partition assignments.
     *
     * @throws IllegalStateException if group does not exist or topic mismatches.
     * @throws java.sql.SQLException on database errors during join.
     */
    suspend fun consumer(config: ConsumerConfig): Consumer

    // --- Updated close() ---
    override fun close() {
        // 1. Cancel the CoroutineScope (stops all heartbeats)
        // 2. Close ConnectionManager (closes all pooled + pinned connections)
    }

    class Builder {
        // ... existing builder methods ...

        /** Optional: provide a custom CoroutineScope. Default: SupervisorJob() + Dispatchers.IO */
        fun coroutineScope(scope: CoroutineScope): Builder = TODO()

        fun build(): JpgmqClient = TODO()
    }
}
```
