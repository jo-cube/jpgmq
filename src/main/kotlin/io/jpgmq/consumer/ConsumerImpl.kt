package io.jpgmq.consumer

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.TopicConfig
import io.jpgmq.rebalance.MemberStatus
import io.jpgmq.rebalance.MembershipHeartbeat
import io.jpgmq.rebalance.RebalanceCoordinator
import io.jpgmq.rebalance.RebalanceListener
import io.jpgmq.retention.RetentionJob
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import java.util.UUID

/**
 * Implementation of the Consumer interface.
 *
 * Orchestrates OffsetStore, PartitionFetcher map, RebalanceCoordinator,
 * and MembershipHeartbeat to provide the poll-commit-resume loop.
 *
 * Lifecycle:
 *   1. create() validates group/topic, generates memberId, creates coordinator
 *   2. coordinator.join() inserts membership, waits delay, runs rebalance
 *   3. heartbeat loop starts (background coroutine)
 *   4. poll()/commit() are callable
 *   5. close() cancels heartbeat → coordinator.leave() → cleanup
 */
internal class ConsumerImpl private constructor(
    private val config: ConsumerConfig,
    private val client: JpgmqClient,
    private val coordinator: RebalanceCoordinator,
    private val offsetStore: OffsetStore,
    private val topicConfig: TopicConfig
) : Consumer, RebalanceListener {

    private val memberId: String = coordinator.memberId
    private var heartbeatJob: Job? = null
    private val retentionJobs = mutableMapOf<Int, Job>()

    override suspend fun poll(): List<ConsumerRecord> {
        if (coordinator.status != MemberStatus.STABLE) return emptyList()

        val deadline = System.currentTimeMillis() + config.pollTimeoutMs

        while (System.currentTimeMillis() < deadline) {
            if (coordinator.status != MemberStatus.STABLE) return emptyList()

            val records = mutableListOf<ConsumerRecord>()
            for ((_, fetcher) in coordinator.fetchers) {
                try {
                    records.addAll(fetcher.fetch(config.maxRecordsPerPartition))
                } catch (e: java.sql.SQLException) {
                    // Pinned connection failed — mark for rejoin so the consumer
                    // re-enters the group and re-acquires partition locks
                    coordinator.status = MemberStatus.JOINING
                    return emptyList()
                }
            }

            if (records.isNotEmpty()) {
                return records
            }

            delay(100) // Wait before retry
        }

        return emptyList()
    }

    override suspend fun commit(partitionNum: Int, offset: Long) {
        require(partitionNum in coordinator.assignedPartitions) {
            "Partition $partitionNum is not currently assigned to this consumer"
        }
        offsetStore.commit(config.groupId, config.topicName, partitionNum, offset)
    }

    override suspend fun commitAll(offsets: Map<Int, Long>) {
        val assigned = coordinator.assignedPartitions
        for (partitionNum in offsets.keys) {
            require(partitionNum in assigned) {
                "Partition $partitionNum is not currently assigned to this consumer"
            }
        }
        offsetStore.commitAll(config.groupId, config.topicName, offsets)
    }

    override suspend fun lag(): Map<Int, Long> {
        if (coordinator.status != MemberStatus.STABLE) return emptyMap()

        return client.connectionManager.withPooledConnection { conn ->
            val result = mutableMapOf<Int, Long>()
            for (partitionNum in coordinator.assignedPartitions) {
                val committed = offsetStore.getCommitted(config.groupId, config.topicName, partitionNum)
                val watermark = client.watermarkTracker.safeWatermark(conn, config.topicName, partitionNum)
                result[partitionNum] = maxOf(0, watermark - committed)
            }
            result
        }
    }

    override fun assignedPartitions(): Set<Int> = coordinator.assignedPartitions

    // ─── RebalanceListener ───────────────────────────────────────────────────

    override fun onPartitionsAssigned(partitions: Set<Int>) {
        for (partitionNum in partitions) {
            val fetcher = coordinator.fetchers[partitionNum] ?: continue
            val job = RetentionJob(
                topicName = config.topicName,
                partitionNum = partitionNum,
                topicConfig = topicConfig,
                pinnedConn = fetcher.pinnedConn,
                intervalMs = client.retentionIntervalMs,
                scope = client.scope
            ).start()
            if (job != null) retentionJobs[partitionNum] = job
        }
    }

    override fun onPartitionsRevoked(partitions: Set<Int>) {
        for (partitionNum in partitions) {
            retentionJobs.remove(partitionNum)?.cancel()
        }
    }

    // ─── Lifecycle ───────────────────────────────────────────────────────────

    override fun close() {
        // 1. Cancel heartbeat
        try {
            heartbeatJob?.cancel()
        } catch (_: Exception) { /* best effort */ }

        // 2. Cancel all retention jobs
        try {
            retentionJobs.values.forEach { it.cancel() }
            retentionJobs.clear()
        } catch (_: Exception) { /* best effort */ }

        // 3. Leave group (releases advisory locks, closes pinned connections)
        try {
            runBlocking { coordinator.leave() }
        } catch (_: Exception) { /* best effort */ }
    }

    companion object {
        /**
         * Factory method: validates group/topic, creates coordinator, joins group,
         * starts heartbeat. Returns a ready-to-poll Consumer.
         */
        suspend fun create(config: ConsumerConfig, client: JpgmqClient): ConsumerImpl {
            // 1. Validate group exists and topic matches, join topics table for partition_count
            val (partitionCount, rebalanceDelayMs, topicConfig) = client.connectionManager.withPooledConnection { conn ->
                conn.prepareStatement(
                    """SELECT cg.topic_name, t.partition_count, cg.rebalance_delay_ms,
                              t.compacted, t.retention_ms
                       FROM pgmq_consumer_groups cg
                       JOIN pgmq_topics t ON t.topic_name = cg.topic_name
                       WHERE cg.group_id = ?"""
                ).use { stmt ->
                    stmt.setString(1, config.groupId)
                    stmt.executeQuery().use { rs ->
                        check(rs.next()) {
                            "Consumer group '${config.groupId}' does not exist. Create it first."
                        }
                        val dbTopic = rs.getString("topic_name")
                        check(dbTopic == config.topicName) {
                            "Config topicName '${config.topicName}' does not match group's topic '$dbTopic'"
                        }
                        val partCount = rs.getInt("partition_count")
                        val rebalDelay = rs.getLong("rebalance_delay_ms")
                        val tc = TopicConfig(
                            topicName = dbTopic,
                            partitionCount = partCount,
                            compacted = rs.getBoolean("compacted"),
                            retentionMs = rs.getLong("retention_ms").let { if (rs.wasNull()) null else it }
                        )
                        Triple(partCount, rebalDelay, tc)
                    }
                }
            }

            // 2. Generate unique member ID
            val memberId = UUID.randomUUID().toString()

            // 3. Create components
            val offsetStore = OffsetStore(client.connectionManager)
            val coordinator = RebalanceCoordinator(
                memberId = memberId,
                groupId = config.groupId,
                topicName = config.topicName,
                partitionCount = partitionCount,
                connectionManager = client.connectionManager,
                offsetStore = offsetStore,
                watermarkTracker = client.watermarkTracker,
                instrumentation = client.instrumentation,
                scope = client.scope,
                rebalanceDelayMs = rebalanceDelayMs
            )

            // 4. Join group (insert membership, delay, rebalance)
            coordinator.join()

            // 5. Start heartbeat
            val impl = ConsumerImpl(config, client, coordinator, offsetStore, topicConfig)
            coordinator.rebalanceListener = impl
            impl.heartbeatJob = MembershipHeartbeat(
                memberId = memberId,
                groupId = config.groupId,
                coordinator = coordinator,
                connectionManager = client.connectionManager,
                heartbeatIntervalMs = config.heartbeatIntervalMs,
                sessionTimeoutMs = config.sessionTimeoutMs,
                scope = client.scope
            ).start()

            return impl
        }
    }
}
