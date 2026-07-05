package io.jpgmq.consumer

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.TopicConfig
import io.jpgmq.rebalance.MemberStatus
import io.jpgmq.rebalance.MembershipHeartbeat
import io.jpgmq.rebalance.RebalanceCoordinator
import io.jpgmq.rebalance.RebalanceListener
import io.jpgmq.retention.RetentionJob
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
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

    override suspend fun poll(): List<ConsumerRecord> = withContext(Dispatchers.IO) {
        if (coordinator.status != MemberStatus.STABLE) return@withContext emptyList()

        val deadline = System.currentTimeMillis() + config.pollTimeoutMs

        while (System.currentTimeMillis() < deadline) {
            if (coordinator.status != MemberStatus.STABLE) return@withContext emptyList()

            val records = mutableListOf<ConsumerRecord>()
            for ((partitionNum, fetcher) in coordinator.fetchers) {
                try {
                    records.addAll(fetcher.fetch(config.maxRecordsPerPartition))
                } catch (e: java.sql.SQLException) {
                    coordinator.recoverPartitionConnection(partitionNum)
                    return@withContext emptyList()
                }
            }

            if (records.isNotEmpty()) {
                return@withContext records
            }

            delay(100)
        }

        emptyList()
    }

    override suspend fun commit(partitionNum: Int, offset: Long) = withContext(Dispatchers.IO) {
        require(partitionNum in coordinator.assignedPartitions) {
            "Partition $partitionNum is not currently assigned to this consumer"
        }
        offsetStore.commit(config.groupId, config.topicName, partitionNum, offset)
    }

    override suspend fun commitAll(offsets: Map<Int, Long>) = withContext(Dispatchers.IO) {
        val assigned = coordinator.assignedPartitions
        for (partitionNum in offsets.keys) {
            require(partitionNum in assigned) {
                "Partition $partitionNum is not currently assigned to this consumer"
            }
        }
        offsetStore.commitAll(config.groupId, config.topicName, offsets)
    }

    override suspend fun lag(): Map<Int, Long> = withContext(Dispatchers.IO) {
        if (coordinator.status != MemberStatus.STABLE) return@withContext emptyMap()

        client.connectionManager.withPooledConnection { conn ->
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

    override fun onPartitionsAssigned(partitions: Set<Int>) {
        for (partitionNum in partitions) {
            val job = RetentionJob(
                topicName = config.topicName,
                partitionNum = partitionNum,
                topicConfig = topicConfig,
                connectionManager = client.connectionManager,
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

    override fun close() {
        try {
            heartbeatJob?.cancel()
        } catch (_: Exception) { /* best effort */ }

        try {
            retentionJobs.values.forEach { it.cancel() }
            retentionJobs.clear()
        } catch (_: Exception) { /* best effort */ }

        try {
            runBlocking { coordinator.leave() }
        } catch (_: Exception) { /* best effort */ }
    }

    companion object {
        /**
         * Factory method: validates group/topic, creates coordinator, joins group,
         * starts heartbeat. Returns a ready-to-poll Consumer.
         */
        suspend fun create(config: ConsumerConfig, client: JpgmqClient): ConsumerImpl = withContext(Dispatchers.IO) {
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

            val memberId = UUID.randomUUID().toString()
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
                rebalanceDelayMs = rebalanceDelayMs
            )

            val impl = ConsumerImpl(config, client, coordinator, offsetStore, topicConfig)
            coordinator.rebalanceListener = impl

            coordinator.join()

            impl.heartbeatJob = MembershipHeartbeat(
                memberId = memberId,
                groupId = config.groupId,
                coordinator = coordinator,
                connectionManager = client.connectionManager,
                heartbeatIntervalMs = config.heartbeatIntervalMs,
                sessionTimeoutMs = config.sessionTimeoutMs,
                scope = client.scope
            ).start()

            impl
        }
    }
}
