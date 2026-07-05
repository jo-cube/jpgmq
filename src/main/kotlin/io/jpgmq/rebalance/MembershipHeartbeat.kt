package io.jpgmq.rebalance

import io.jpgmq.connection.ConnectionManager
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlin.coroutines.ContinuationInterceptor

/**
 * Background coroutine that maintains membership liveness and detects changes.
 *
 * Responsibilities:
 *   1. Periodically UPDATE heartbeat_at for this member (keeps membership alive).
 *   2. Check for epoch changes (detect rebalances run by other members).
 *   3. Scan for stale members (heartbeat older than sessionTimeoutMs).
 *   4. Trigger rebalance when stale members are found and removed.
 *
 * Safety:
 *   - Self-eviction prevention: stale member DELETE always excludes own member_id.
 *   - All timestamp comparisons use server-side now() (no client clock dependency).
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
     */
    fun start(): Job = scope.launch(scope.coroutineContext[ContinuationInterceptor] ?: Dispatchers.IO) {
        while (isActive) {
            try {
                heartbeatIteration()
            } catch (_: Exception) {
                // Heartbeat errors are non-fatal; retry on next interval
            }
            delay(heartbeatIntervalMs)
        }
    }

    private suspend fun heartbeatIteration() {
        val (dbEpoch, staleMembersDeleted) = connectionManager.withPooledConnection { conn ->
            // 1. Update own heartbeat
            conn.prepareStatement(
                "UPDATE pgmq_group_members SET heartbeat_at = now() WHERE group_id = ? AND member_id = ?"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeUpdate()
            }

            // 2. Check epoch — detect rebalances run by other members
            var dbEpoch = 0
            conn.prepareStatement(
                "SELECT rebalance_epoch FROM pgmq_consumer_groups WHERE group_id = ?"
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.executeQuery().use { rs ->
                    if (rs.next()) dbEpoch = rs.getInt(1)
                }
            }

            // 3. Delete stale members (never self-evict)
            val deleted = conn.prepareStatement(
                """DELETE FROM pgmq_group_members
                   WHERE group_id = ? AND member_id != ?
                     AND heartbeat_at < now() - (? || ' milliseconds')::interval"""
            ).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.setString(3, sessionTimeoutMs.toString())
                stmt.executeUpdate()
            }

            dbEpoch to (deleted > 0)
        }

        if (dbEpoch > coordinator.currentEpoch) {
            coordinator.applyNewAssignment(dbEpoch)
        }

        // Retry after releasing the heartbeat connection to avoid nested pool acquisition.
        coordinator.retryPendingLocks()

        // 4. Trigger rebalance if we removed stale members
        if (staleMembersDeleted) {
            coordinator.runRebalance()
        }
    }
}
