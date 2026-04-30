package io.jpgmq.admin

/**
 * Configuration for topic creation.
 */
data class TopicConfig(
    val topicName: String,
    val partitionCount: Int = 4,
    val compacted: Boolean = false,
    val retentionMs: Long? = null
)

/**
 * Result of topic creation — either newly created or already existing.
 */
sealed class TopicCreateResult {
    data class Created(val config: TopicConfig) : TopicCreateResult()
    data class AlreadyExists(val existingConfig: TopicConfig) : TopicCreateResult()
}
