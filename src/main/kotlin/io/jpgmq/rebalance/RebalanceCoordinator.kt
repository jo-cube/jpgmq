package io.jpgmq.rebalance

import io.jpgmq.connection.ConnectionManager
import io.jpgmq.consumer.OffsetStore
import io.jpgmq.consumer.PartitionFetcher
import io.jpgmq.internal.AdvisoryLockClass
import io.jpgmq.internal.AdvisoryLocks
import io.jpgmq.internal.advisoryLock
import io.jpgmq.internal.releaseAdvisoryLock
import io.jpgmq.internal.tryAdvisoryLock
import io.jpgmq.otel.Instrumentation
import io.jpgmq.watermark.WatermarkTracker
import kotlinx.coroutines.delay
import java.sql.Connection
import java.util.concurrent.ConcurrentHashMap

/**
 * Manages consumer group membership, partition assignment, and rebalance lifecycle.
 *
 * Concurrency:
 *   - @Volatile fields (currentEpoch, assignedPartitions, status) are safe for
 *     concurrent reads. Writes are serialized by the advisory lock or single-writer
 *     heartbeat loop.
 *   - runRebalance() is serialized per (group, topic) by a blocking advisory lock.
 *
 * Advisory lock usage:
 *   - Rebalance lock: pg_advisory_lock(class=3, key) — blocking.
 *   - Partition locks: pg_try_advisory_lock(class=2, key) — non-blocking.
 */
/**
 * Listener for partition assignment changes during rebalance.
 * ConsumerImpl implements this to start/stop retention jobs.
 */
interface RebalanceListener {
    fun onPartitionsAssigned(partitions: Set<Int>)
    fun onPartitionsRevoked(partitions: Set<Int>)
}

class RebalanceCoordinator(
    val memberId: String,
    private val groupId: String,
    private val topicName: String,
    private val partitionCount: Int,
    private val connectionManager: ConnectionManager,
    private val offsetStore: OffsetStore,
    private val watermarkTracker: WatermarkTracker,
    private val instrumentation: Instrumentation,
    private val rebalanceDelayMs: Long = 500
) {
    /** Optional listener for partition lifecycle events. */
    var rebalanceListener: RebalanceListener? = null
    @Volatile
    var currentEpoch: Int = 0
        private set

    @Volatile
    var assignedPartitions: Set<Int> = emptySet()
        private set

    @Volatile
    var status: MemberStatus = MemberStatus.JOINING
        internal set

    private val fetcherMap = ConcurrentHashMap<Int, PartitionFetcher>()
    private val pinnedConnections = ConcurrentHashMap<Int, Connection>()

    val fetchers: Map<Int, PartitionFetcher>
        get() = fetcherMap.toMap()

    private val rebalanceLockKey = AdvisoryLocks.rebalanceKey(groupId, topicName)

    /**
     * Join the consumer group.
     *
     * Steps:
     *   1. INSERT membership row
     *   2. Read rebalance_delay_ms
     *   3. delay(rebalance_delay_ms)
     *   4. runRebalance()
     */
    suspend fun join() {
        // 1. Insert membership
        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                """INSERT INTO pgmq_group_members (group_id, member_id, status, heartbeat_at)
                   VALUES (?, ?, 'joining', now())
                   ON CONFLICT (group_id, member_id) DO UPDATE SET heartbeat_at = now(), status = 'joining'"""
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeUpdate()
            }
        }

        // 2+3. Delay to batch concurrent joiners
        delay(rebalanceDelayMs)

        // 4. Run rebalance
        runRebalance()
    }

    /**
     * Execute a rebalance round. Serialized by blocking advisory lock.
     */
    internal suspend fun runRebalance() {
        connectionManager.withPooledConnection { conn ->
            val previousAutoCommit = conn.autoCommit
            conn.advisoryLock(AdvisoryLockClass.REBALANCE, rebalanceLockKey)
            try {
                conn.autoCommit = false
                // Fetch active members
                val members = mutableListOf<String>()
                conn.prepareStatement(
                    "SELECT member_id FROM pgmq_group_members WHERE group_id = ? ORDER BY member_id"
                ).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.executeQuery().use { rs ->
                        while (rs.next()) members.add(rs.getString(1))
                    }
                }

                if (members.isEmpty()) {
                    // No members — clear all assignments
                    conn.prepareStatement(
                        "DELETE FROM pgmq_partition_assignments WHERE group_id = ?"
                    ).use { stmt ->
                        stmt.setString(1, groupId)
                        stmt.executeUpdate()
                    }
                } else {
                    // Fetch current assignments
                    val currentAssignments = mutableMapOf<Int, String>()
                    conn.prepareStatement(
                        """SELECT partition_num, member_id FROM pgmq_partition_assignments
                           WHERE group_id = ?"""
                    ).use { stmt ->
                        stmt.setString(1, groupId)
                        stmt.executeQuery().use { rs ->
                            while (rs.next()) {
                                currentAssignments[rs.getInt(1)] = rs.getString(2)
                            }
                        }
                    }

                    // Compute new assignment
                    val newAssignment = StickyRoundRobin.assign(members, currentAssignments, partitionCount)

                    // Write atomically: DELETE all + INSERT new
                    conn.prepareStatement(
                        "DELETE FROM pgmq_partition_assignments WHERE group_id = ?"
                    ).use { stmt ->
                        stmt.setString(1, groupId)
                        stmt.executeUpdate()
                    }

                    // Read current epoch for the assignment rows
                    var nextEpoch = 0
                    conn.prepareStatement(
                        "SELECT rebalance_epoch FROM pgmq_consumer_groups WHERE group_id = ?"
                    ).use { stmt ->
                        stmt.setString(1, groupId)
                        stmt.executeQuery().use { rs ->
                            if (rs.next()) nextEpoch = rs.getInt(1) + 1
                        }
                    }

                    conn.prepareStatement(
                        """INSERT INTO pgmq_partition_assignments (group_id, topic_name, partition_num, member_id, epoch)
                           VALUES (?, ?, ?, ?, ?)"""
                    ).use { stmt ->
                        for ((partition, member) in newAssignment) {
                            stmt.setString(1, groupId)
                            stmt.setString(2, topicName)
                            stmt.setInt(3, partition)
                            stmt.setString(4, member)
                            stmt.setInt(5, nextEpoch)
                            stmt.addBatch()
                        }
                        stmt.executeBatch()
                    }
                }

                // Increment epoch
                conn.prepareStatement(
                    """UPDATE pgmq_consumer_groups
                       SET rebalance_epoch = rebalance_epoch + 1
                       WHERE group_id = ?"""
                ).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.executeUpdate()
                }

                // Set all members stable
                conn.prepareStatement(
                    "UPDATE pgmq_group_members SET status = 'stable' WHERE group_id = ?"
                ).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.executeUpdate()
                }
                conn.commit()
            } catch (e: Exception) {
                try {
                    conn.rollback()
                } catch (_: Exception) {
                    // Preserve the original failure.
                }
                throw e
            } finally {
                try {
                    conn.autoCommit = true
                    conn.releaseAdvisoryLock(AdvisoryLockClass.REBALANCE, rebalanceLockKey)
                } finally {
                    conn.autoCommit = previousAutoCommit
                }
            }
        }

        instrumentation.recordRebalance(topicName, groupId)

        // Apply the new assignment locally
        applyNewAssignmentFromDb()
    }

    /**
     * Re-read own assignments from DB and adjust local fetchers.
     */
    internal fun applyNewAssignment(newEpoch: Int) {
        currentEpoch = newEpoch
        applyNewAssignmentFromDb()
    }

    private fun applyNewAssignmentFromDb() {
        val newPartitions = mutableSetOf<Int>()

        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                """SELECT partition_num FROM pgmq_partition_assignments
                   WHERE group_id = ? AND member_id = ?"""
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeQuery().use { rs ->
                    while (rs.next()) newPartitions.add(rs.getInt(1))
                }
            }

            // Read current epoch
            conn.prepareStatement(
                "SELECT rebalance_epoch FROM pgmq_consumer_groups WHERE group_id = ?"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.executeQuery().use { rs ->
                    if (rs.next()) currentEpoch = rs.getInt(1)
                }
            }
        }

        val currentPartitions = assignedPartitions

        // Release revoked partitions
        val revoked = currentPartitions - newPartitions
        if (revoked.isNotEmpty()) {
            rebalanceListener?.onPartitionsRevoked(revoked)
        }
        for (p in revoked) {
            fetcherMap.remove(p)
            pinnedConnections.remove(p)?.let(connectionManager::releasePinnedConnection)
        }

        // Acquire new partitions
        val added = newPartitions - currentPartitions
        for (p in added) {
            val pinnedConn = connectionManager.acquirePinnedConnection()
            val lockKey = AdvisoryLocks.partitionKey(groupId, topicName, p)
            val acquired = pinnedConn.tryAdvisoryLock(AdvisoryLockClass.PARTITION_CONSUMER, lockKey)
            if (acquired) {
                pinnedConnections[p] = pinnedConn
                fetcherMap[p] = PartitionFetcher(
                    pinnedConn = pinnedConn,
                    topicName = topicName,
                    partitionNum = p,
                    watermarkTracker = watermarkTracker,
                    offsetStore = offsetStore,
                    instrumentation = instrumentation,
                    groupId = groupId
                )
            } else {
                // Could not acquire lock — another consumer still holds it
                connectionManager.releasePinnedConnection(pinnedConn)
            }
        }

        assignedPartitions = newPartitions.intersect(fetcherMap.keys)
        status = MemberStatus.STABLE

        // Notify listener of newly acquired partitions
        val actuallyAdded = added.intersect(fetcherMap.keys)
        if (actuallyAdded.isNotEmpty()) {
            rebalanceListener?.onPartitionsAssigned(actuallyAdded)
        }
    }

    /**
     * Retry lock acquisition for partitions that are assigned (per DB) but not yet locked locally.
     * This handles the race where a rebalance assigns partitions to us, but the previous owner
     * hadn't released advisory locks at the time we first tried.
     */
    fun retryPendingLocks() {
        // Read DB-assigned partitions for this member
        val dbAssigned = mutableSetOf<Int>()
        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                """SELECT partition_num FROM pgmq_partition_assignments
                   WHERE group_id = ? AND member_id = ?"""
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeQuery().use { rs ->
                    while (rs.next()) dbAssigned.add(rs.getInt(1))
                }
            }
        }

        // Try to acquire locks for partitions we're assigned but don't yet hold
        val missing = dbAssigned - fetcherMap.keys
        for (p in missing) {
            val pinnedConn = connectionManager.acquirePinnedConnection()
            val lockKey = AdvisoryLocks.partitionKey(groupId, topicName, p)
            val acquired = pinnedConn.tryAdvisoryLock(AdvisoryLockClass.PARTITION_CONSUMER, lockKey)
            if (acquired) {
                pinnedConnections[p] = pinnedConn
                fetcherMap[p] = PartitionFetcher(
                    pinnedConn = pinnedConn,
                    topicName = topicName,
                    partitionNum = p,
                    watermarkTracker = watermarkTracker,
                    offsetStore = offsetStore,
                    instrumentation = instrumentation,
                    groupId = groupId
                )
            } else {
                connectionManager.releasePinnedConnection(pinnedConn)
            }
        }

        // Update assignedPartitions to reflect current lock state
        if (missing.isNotEmpty()) {
            assignedPartitions = dbAssigned.intersect(fetcherMap.keys)
        }
    }

    /**
     * Graceful leave.
     */
    suspend fun leave() {
        status = MemberStatus.LEAVING

        // Release all partition locks and close fetchers
        for (p in fetcherMap.keys.toList()) {
            fetcherMap.remove(p)
            pinnedConnections.remove(p)?.let(connectionManager::releasePinnedConnection)
        }
        fetcherMap.clear()
        pinnedConnections.clear()
        assignedPartitions = emptySet()

        // Delete membership
        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                "DELETE FROM pgmq_group_members WHERE group_id = ? AND member_id = ?"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeUpdate()
            }
        }

        // Final rebalance (so freed partitions are reassigned)
        runRebalance()
    }
}
