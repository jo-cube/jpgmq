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
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.delay
import kotlinx.coroutines.withContext
import java.sql.Connection
import java.util.concurrent.ConcurrentHashMap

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

    suspend fun join() {
        withContext(Dispatchers.IO) {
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
        }

        delay(rebalanceDelayMs)
        runRebalance()
    }

    internal suspend fun runRebalance() = withContext(Dispatchers.IO) {
        connectionManager.withPooledConnection { conn ->
            val previousAutoCommit = conn.autoCommit
            conn.advisoryLock(AdvisoryLockClass.REBALANCE, rebalanceLockKey)
            try {
                conn.autoCommit = false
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
                    conn.prepareStatement(
                        "DELETE FROM pgmq_partition_assignments WHERE group_id = ?"
                    ).use { stmt ->
                        stmt.setString(1, groupId)
                        stmt.executeUpdate()
                    }
                } else {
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

                    val newAssignment = StickyRoundRobin.assign(members, currentAssignments, partitionCount)

                    conn.prepareStatement(
                        "DELETE FROM pgmq_partition_assignments WHERE group_id = ?"
                    ).use { stmt ->
                        stmt.setString(1, groupId)
                        stmt.executeUpdate()
                    }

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

                conn.prepareStatement(
                    """UPDATE pgmq_consumer_groups
                       SET rebalance_epoch = rebalance_epoch + 1
                       WHERE group_id = ?"""
                ).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.executeUpdate()
                }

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
        applyNewAssignmentFromDb()
    }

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

        val revoked = currentPartitions - newPartitions
        if (revoked.isNotEmpty()) {
            rebalanceListener?.onPartitionsRevoked(revoked)
        }
        for (p in revoked) {
            fetcherMap.remove(p)
            pinnedConnections.remove(p)?.let(connectionManager::releasePinnedConnection)
        }

        val added = newPartitions - currentPartitions
        for (p in added) {
            tryAcquirePartition(p)
        }

        assignedPartitions = newPartitions.intersect(fetcherMap.keys)
        status = if (assignedPartitions.size == newPartitions.size) MemberStatus.STABLE else MemberStatus.JOINING

        val actuallyAdded = added.intersect(fetcherMap.keys)
        if (actuallyAdded.isNotEmpty()) {
            rebalanceListener?.onPartitionsAssigned(actuallyAdded)
        }
    }

    fun retryPendingLocks() {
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

        val before = fetcherMap.keys.toSet()
        val missing = dbAssigned - fetcherMap.keys
        for (p in missing) {
            tryAcquirePartition(p)
        }

        assignedPartitions = dbAssigned.intersect(fetcherMap.keys)
        status = if (assignedPartitions.size == dbAssigned.size) MemberStatus.STABLE else MemberStatus.JOINING

        val acquired = assignedPartitions - before
        if (acquired.isNotEmpty()) {
            rebalanceListener?.onPartitionsAssigned(acquired)
        }
    }

    fun recoverPartitionConnection(partitionNum: Int) {
        fetcherMap.remove(partitionNum)
        pinnedConnections.remove(partitionNum)?.let(connectionManager::releasePinnedConnection)
        assignedPartitions = assignedPartitions - partitionNum
        status = MemberStatus.JOINING
        retryPendingLocks()
    }

    private fun tryAcquirePartition(partitionNum: Int) {
        val pinnedConn = connectionManager.acquirePinnedConnection()
        val lockKey = AdvisoryLocks.partitionKey(groupId, topicName, partitionNum)
        val acquired = pinnedConn.tryAdvisoryLock(AdvisoryLockClass.PARTITION_CONSUMER, lockKey)
        if (acquired) {
            pinnedConnections[partitionNum] = pinnedConn
            fetcherMap[partitionNum] = PartitionFetcher(
                pinnedConn = pinnedConn,
                topicName = topicName,
                partitionNum = partitionNum,
                watermarkTracker = watermarkTracker,
                offsetStore = offsetStore,
                instrumentation = instrumentation,
                groupId = groupId
            )
        } else {
            connectionManager.releasePinnedConnection(pinnedConn)
        }
    }

    suspend fun leave() = withContext(Dispatchers.IO) {
        status = MemberStatus.LEAVING

        for (p in fetcherMap.keys.toList()) {
            fetcherMap.remove(p)
            pinnedConnections.remove(p)?.let(connectionManager::releasePinnedConnection)
        }
        fetcherMap.clear()
        pinnedConnections.clear()
        assignedPartitions = emptySet()

        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement(
                "DELETE FROM pgmq_group_members WHERE group_id = ? AND member_id = ?"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeUpdate()
            }
        }

        runRebalance()
    }
}
