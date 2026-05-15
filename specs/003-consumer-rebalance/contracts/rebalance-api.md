# Contract: Rebalance API

**Package**: `io.jpgmq.rebalance`  
**Type**: Kotlin classes (internal coordination, not directly called by users)

## MemberStatus.kt

```kotlin
package io.jpgmq.rebalance

/**
 * Lifecycle state of a consumer member within a group.
 */
enum class MemberStatus {
    /** Member registered, waiting for rebalance to complete. poll() returns empty. */
    JOINING,
    /** Member has valid assignments, actively polling. */
    STABLE,
    /** Member is shutting down, releasing resources. */
    LEAVING
}
```

## RebalanceCoordinator.kt

```kotlin
package io.jpgmq.rebalance

import io.jpgmq.connection.ConnectionManager
import io.jpgmq.consumer.PartitionFetcher
import io.jpgmq.consumer.OffsetStore
import io.jpgmq.watermark.WatermarkTracker
import io.jpgmq.otel.Instrumentation
import kotlinx.coroutines.CoroutineScope
import java.sql.Connection

/**
 * Manages consumer group membership, partition assignment, and rebalance lifecycle.
 *
 * Lifecycle: Created by ConsumerImpl during initialization. Destroyed on close().
 *
 * Concurrency:
 *   - @Volatile fields (currentEpoch, assignedPartitions, status) are safe for
 *     concurrent reads. Writes are serialized by the advisory lock or single-writer
 *     heartbeat loop.
 *   - runRebalance() is serialized per (group, topic) by a blocking advisory lock.
 *
 * Advisory lock usage:
 *   - Rebalance lock: pg_advisory_lock(class=3, key) — blocking. Ensures only one
 *     instance computes and writes assignments at any time.
 *   - Partition locks: pg_try_advisory_lock(class=2, key) — non-blocking. Verifies
 *     exclusive ownership of partition on pinned connection.
 *
 * @param memberId UUID generated at consumer construction time.
 * @param groupId Consumer group ID.
 * @param topicName Topic being consumed.
 * @param partitionCount Number of partitions for the topic.
 * @param connectionManager For pooled connections (membership queries, rebalance).
 * @param offsetStore For reading committed offsets when creating fetchers.
 * @param watermarkTracker For bounding reads in fetchers.
 * @param instrumentation For recording consumer metrics and OTel context extraction.
 * @param scope Coroutine scope for async operations.
 */
class RebalanceCoordinator(
    private val memberId: String,
    private val groupId: String,
    private val topicName: String,
    private val partitionCount: Int,
    private val connectionManager: ConnectionManager,
    private val offsetStore: OffsetStore,
    private val watermarkTracker: WatermarkTracker,
    private val instrumentation: Instrumentation,
    private val scope: CoroutineScope
) {
    /** Current rebalance epoch known to this member. */
    @Volatile var currentEpoch: Int = 0
        private set

    /** Set of partition numbers currently assigned to this member. */
    @Volatile var assignedPartitions: Set<Int> = emptySet()
        private set

    /** Current lifecycle status. */
    @Volatile var status: MemberStatus = MemberStatus.JOINING
        private set

    /** Map of partition number to active fetcher (one pinned connection each). */
    val fetchers: Map<Int, PartitionFetcher>
        get() = TODO("Returns current fetcher map")

    /**
     * Join the consumer group.
     *
     * Steps:
     *   1. INSERT membership row (status='joining', heartbeat_at=now())
     *   2. Read rebalance_delay_ms from pgmq_consumer_groups
     *   3. delay(rebalance_delay_ms) — batch concurrent joiners
     *   4. runRebalance() — acquire lock, compute, write, apply
     *
     * After this method returns:
     *   - status = STABLE
     *   - assignedPartitions is populated
     *   - PartitionFetchers are running for each assigned partition
     *
     * @throws java.sql.SQLException on database errors.
     */
    suspend fun join()

    /**
     * Execute a rebalance round.
     *
     * Acquires the blocking rebalance advisory lock, computes sticky round-robin
     * assignment, writes it atomically, and applies locally.
     *
     * Called by:
     *   - join() (after delay)
     *   - MembershipHeartbeat (after deleting stale members)
     *   - leave() (immediate, no delay)
     *
     * Thread safety: Serialized by advisory lock. Multiple concurrent calls wait.
     */
    internal suspend fun runRebalance()

    /**
     * Apply assignment changes detected by epoch advancement.
     *
     * Called by MembershipHeartbeat when DB epoch > local epoch.
     * Re-reads own assignments, adjusts locks and fetchers.
     *
     * @param newEpoch The new epoch detected from the database.
     */
    internal fun applyNewAssignment(newEpoch: Int)

    /**
     * Graceful leave.
     *
     * Steps:
     *   1. Set status = LEAVING
     *   2. Release all partition advisory locks (close pinned connections)
     *   3. Stop all PartitionFetchers
     *   4. DELETE membership row
     *   5. runRebalance() (immediate — reassign freed partitions)
     *
     * May block briefly if another rebalance is in progress (advisory lock wait).
     */
    suspend fun leave()
}
```

## MembershipHeartbeat.kt

```kotlin
package io.jpgmq.rebalance

import io.jpgmq.connection.ConnectionManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job

/**
 * Background coroutine that maintains membership liveness and detects changes.
 *
 * Responsibilities:
 *   1. Periodically UPDATE heartbeat_at for this member (keeps membership alive).
 *   2. Check for epoch changes (detect rebalances run by other members).
 *   3. Scan for stale members (heartbeat older than sessionTimeoutMs).
 *   4. Trigger rebalance when stale members are found.
 *
 * Lifecycle:
 *   - start() launches the coroutine, returns the Job handle.
 *   - Cancelled by cancelling the job or the enclosing scope.
 *   - Started after join() completes, cancelled before leave().
 *
 * Safety:
 *   - Self-eviction prevention: stale member DELETE always excludes own member_id.
 *   - All timestamp comparisons use server-side now() (no client clock dependency).
 *   - Redundant stale-member cleanup by concurrent members is harmless.
 *
 * @param memberId This consumer's UUID.
 * @param groupId Consumer group ID.
 * @param coordinator Reference for triggering runRebalance() and applyNewAssignment().
 * @param connectionManager For pooled connections to execute heartbeat queries.
 * @param heartbeatIntervalMs Delay between loop iterations (ms).
 * @param sessionTimeoutMs Threshold for declaring a member stale (ms).
 * @param scope Coroutine scope for the loop (caller-provided).
 */
class MembershipHeartbeat(
    private val memberId: String,
    private val groupId: String,
    private val coordinator: RebalanceCoordinator,
    private val connectionManager: ConnectionManager,
    private val heartbeatIntervalMs: Long = 3_000,
    private val sessionTimeoutMs: Long = 10_000,
    private val scope: CoroutineScope
) {
    /**
     * Start the heartbeat loop. Returns the Job for cancellation.
     *
     * Loop body (every heartbeatIntervalMs):
     *   1. UPDATE pgmq_group_members SET heartbeat_at = now() WHERE member_id = ?
     *   2. SELECT rebalance_epoch → if > local epoch → applyNewAssignment()
     *   3. SELECT count(*) stale members → if > 0 → DELETE stale → runRebalance()
     */
    fun start(): Job
}
```

## StickyRoundRobin.kt

```kotlin
package io.jpgmq.rebalance

/**
 * Pure partition assignment algorithm. No database access, no side effects.
 * Extracted as a standalone object for deterministic unit testing.
 *
 * Algorithm:
 *   1. Retain existing (partition → member) pairs where member is still active.
 *   2. Collect freed partitions (member left, or new partitions added).
 *   3. Sort active members by current assignment count (ascending = least loaded first).
 *   4. Distribute freed partitions round-robin among least-loaded members.
 *
 * Guarantees:
 *   - Every partition [0, partitionCount) is assigned to exactly one member.
 *   - Minimal reassignment: only freed partitions move (sticky).
 *   - Balanced: load difference between most-loaded and least-loaded is at most 1.
 *
 * @param members List of active member IDs. Must be non-empty.
 * @param currentAssignments Existing partition → member mapping from DB.
 * @param partitionCount Total number of partitions to assign.
 * @return New partition → member mapping covering all partitions.
 *
 * @throws IllegalArgumentException if members is empty.
 */
object StickyRoundRobin {
    fun assign(
        members: List<String>,
        currentAssignments: Map<Int, String>,
        partitionCount: Int
    ): Map<Int, String> {
        require(members.isNotEmpty()) { "stickyRoundRobin requires at least one member" }

        val result = mutableMapOf<Int, String>()
        val memberSet = members.toSet()

        // Step 1: Keep existing valid assignments
        for ((partition, member) in currentAssignments) {
            if (member in memberSet && partition < partitionCount) {
                result[partition] = member
            }
        }

        // Step 2: Find unassigned partitions
        val unassigned = (0 until partitionCount).filter { it !in result }

        // Step 3+4: Distribute round-robin to least-loaded
        val sortedMembers = members.sortedBy { m -> result.values.count { it == m } }
        unassigned.forEachIndexed { i, partition ->
            result[partition] = sortedMembers[i % sortedMembers.size]
        }

        return result
    }
}
```
