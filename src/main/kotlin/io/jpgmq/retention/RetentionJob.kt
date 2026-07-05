package io.jpgmq.retention

import io.jpgmq.admin.TopicConfig
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.internal.AdvisoryLockClass
import io.jpgmq.internal.AdvisoryLocks
import io.jpgmq.internal.Naming
import io.jpgmq.internal.releaseAdvisoryLock
import io.jpgmq.internal.tryAdvisoryLock
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.CoroutineScope
import org.slf4j.LoggerFactory
import java.sql.Connection
import kotlin.coroutines.ContinuationInterceptor

/**
 * Per-partition retention configuration.
 */
data class RetentionJobConfig(
    val topicName: String,
    val partitionNum: Int,
    val topicConfig: TopicConfig,
    val intervalMs: Long = 60_000L
)

/**
 * Background retention job for a single partition.
 *
 * Started by the consumer assigned to this partition. Uses a class-4
 * advisory lock for election — only one instance runs per partition
 * across all consumers.
 *
 * Responsibilities:
 *   1. Delete expired records (non-compacted: all; compacted: tombstones only)
 *   2. Clean up abandoned inflight markers (unconditional, 30s threshold)
 *
 * Lifecycle:
 *   - start() attempts to acquire the advisory lock (non-blocking).
 *     If not acquired, returns null (another instance owns this partition).
 *   - The returned Job can be cancelled to stop the retention loop.
 *   - Cancellation releases the advisory lock via finally block.
 */
class RetentionJob(
    private val config: RetentionJobConfig,
    private val connectionManager: ConnectionManager,
    private val scope: CoroutineScope
) {
    constructor(
        topicName: String,
        partitionNum: Int,
        topicConfig: TopicConfig,
        connectionManager: ConnectionManager,
        intervalMs: Long = 60_000L,
        scope: CoroutineScope
    ) : this(
        config = RetentionJobConfig(topicName, partitionNum, topicConfig, intervalMs),
        connectionManager = connectionManager,
        scope = scope
    )
    private val topicName get() = config.topicName
    private val partitionNum get() = config.partitionNum
    private val topicConfig get() = config.topicConfig
    private val intervalMs get() = config.intervalMs

    private val log = LoggerFactory.getLogger(RetentionJob::class.java)
    private val lockKey = AdvisoryLocks.retentionKey(config.topicName, config.partitionNum)

    /**
     * Attempt to start the retention job.
     *
     * @return A coroutine Job if the lock was acquired, or null if another
     *         instance already owns retention for this partition.
     */
    fun start(): Job? {
        val pinnedConn = try {
            connectionManager.acquirePinnedConnection()
        } catch (e: Exception) {
            log.debug("Failed to acquire retention connection for {}:p{}: {}", topicName, partitionNum, e.message)
            return null
        }

        val acquired = try {
            pinnedConn.tryAdvisoryLock(AdvisoryLockClass.RETENTION, lockKey)
        } catch (e: Exception) {
            log.debug("Failed to acquire retention lock for {}:p{}: {}", topicName, partitionNum, e.message)
            connectionManager.releasePinnedConnection(pinnedConn)
            return null
        }

        if (!acquired) {
            log.debug("Retention lock already held for {}:p{}", topicName, partitionNum)
            connectionManager.releasePinnedConnection(pinnedConn)
            return null
        }

        log.info("Acquired retention lock for {}:p{}", topicName, partitionNum)

        return scope.launch(scope.coroutineContext[ContinuationInterceptor] ?: Dispatchers.IO) {
            try {
                while (isActive && !pinnedConn.isClosed) {
                    delay(intervalMs)
                    if (!isActive || pinnedConn.isClosed) break
                    try {
                        runRetention(pinnedConn)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        log.warn("Retention error for {}:p{}: {}", topicName, partitionNum, e.message)
                        if (pinnedConn.isClosed) break
                    }
                    try {
                        cleanupInflight(pinnedConn)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Exception) {
                        log.warn("Inflight GC error for {}:p{}: {}", topicName, partitionNum, e.message)
                        if (pinnedConn.isClosed) break
                    }
                }
            } finally {
                try {
                    if (!pinnedConn.isClosed) {
                        pinnedConn.releaseAdvisoryLock(AdvisoryLockClass.RETENTION, lockKey)
                        log.info("Released retention lock for {}:p{}", topicName, partitionNum)
                    }
                } catch (e: Exception) {
                    log.debug("Failed to release retention lock for {}:p{}: {}", topicName, partitionNum, e.message)
                } finally {
                    connectionManager.releasePinnedConnection(pinnedConn)
                }
            }
        }
    }

    /**
     * Delete expired records from the partition table.
     * - Non-compacted: DELETE all records with produced_at < now() - retention interval
     * - Compacted: DELETE only tombstones (value IS NULL) past retention
     */
    private fun runRetention(pinnedConn: Connection) {
        val retentionMs = topicConfig.retentionMs
        if (retentionMs == null || retentionMs <= 0) return

        val table = Naming.partitionTable(topicName, partitionNum)
        val sql = if (topicConfig.compacted) {
            "DELETE FROM $table WHERE value IS NULL AND produced_at < now() - make_interval(secs => ?)"
        } else {
            "DELETE FROM $table WHERE produced_at < now() - make_interval(secs => ?)"
        }

        val seconds = retentionMs.toDouble() / 1000.0
        pinnedConn.prepareStatement(sql).use { stmt ->
            stmt.setDouble(1, seconds)
            val deleted = stmt.executeUpdate()
            if (deleted > 0) {
                log.debug("Retention deleted {} records from {}:p{}", deleted, topicName, partitionNum)
            }
        }
    }

    /**
     * Clean up abandoned inflight markers older than 30 seconds.
     * Runs unconditionally regardless of retention configuration.
     */
    private fun cleanupInflight(pinnedConn: Connection) {
        val sql = """
            DELETE FROM pgmq_inflight_offsets
            WHERE topic_name = ? AND partition_num = ?
              AND acquired_at < now() - interval '30 seconds'
        """.trimIndent()

        pinnedConn.prepareStatement(sql).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            val deleted = stmt.executeUpdate()
            if (deleted > 0) {
                log.debug("Inflight GC cleaned {} stale markers for {}:p{}", deleted, topicName, partitionNum)
            }
        }
    }
}
