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
        require(groupId.isNotBlank()) { "groupId must not be blank" }
        require(topicName.isNotBlank()) { "topicName must not be blank" }
        require(pollTimeoutMs > 0) { "pollTimeoutMs must be > 0" }
        require(maxRecordsPerPartition > 0) { "maxRecordsPerPartition must be > 0" }
        require(heartbeatIntervalMs > 0) { "heartbeatIntervalMs must be > 0" }
        require(sessionTimeoutMs > heartbeatIntervalMs) {
            "sessionTimeoutMs ($sessionTimeoutMs) must be > heartbeatIntervalMs ($heartbeatIntervalMs)"
        }
    }
}
