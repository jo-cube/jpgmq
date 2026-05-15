package io.jpgmq.consumer

import io.jpgmq.JpgmqClient
import io.jpgmq.rebalance.MemberStatus
import io.jpgmq.rebalance.MembershipHeartbeat
import io.jpgmq.rebalance.RebalanceCoordinator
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
    private val offsetStore: OffsetStore
) : Consumer {

    private val memberId: String = coordinator.memberId
    private var heartbeatJob: Job? = null

    override suspend fun poll(): List<ConsumerRecord> {
        if (coordinator.status != MemberStatus.STABLE) return emptyList()

        val deadline = System.currentTimeMillis() + config.pollTimeoutMs
        val startTime = System.nanoTime()

        while (System.currentTimeMillis() < deadline) {
            if (coordinator.status != MemberStatus.STABLE) return emptyList()

            val records = mutableListOf<ConsumerRecord>()
            for ((_, fetcher) in coordinator.fetchers) {
                try {
                    records.addAll(fetcher.fetch(config.maxRecordsPerPartition))
                } catch (e: java.sql.SQLException) {
                    // Pinned connection failed — trigger rejoin on next poll
                    // For now, skip this partition
                }
            }

            if (records.isNotEmpty()) {
                val durationMs = (System.nanoTime() - startTime) / 1_000_000.0
                client.instrumentation.recordPollLatency(durationMs)
                return records
            }

            delay(100) // Wait before retry
        }

        val durationMs = (System.nanoTime() - startTime) / 1_000_000.0
        client.instrumentation.recordPollLatency(durationMs)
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

    override fun close() {
        heartbeatJob?.cancel()
        kotlinx.coroutines.runBlocking {
            coordinator.leave()
        }
    }

    companion object {
        /**
         * Factory method: validates group/topic, creates coordinator, joins group,
         * starts heartbeat. Returns a ready-to-poll Consumer.
         */
        suspend fun create(config: ConsumerConfig, client: JpgmqClient): ConsumerImpl {
            // 1. Validate group exists and topic matches, join topics table for partition_count
            val (partitionCount, rebalanceDelayMs) = client.connectionManager.withPooledConnection { conn ->
                conn.prepareStatement(
                    """SELECT cg.topic_name, t.partition_count, cg.rebalance_delay_ms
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
                        rs.getInt("partition_count") to rs.getLong("rebalance_delay_ms")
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
            val impl = ConsumerImpl(config, client, coordinator, offsetStore)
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
