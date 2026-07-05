package io.jpgmq.admin

import io.jpgmq.internal.Naming

data class TopicConfig(
    val topicName: String,
    val partitionCount: Int = 4,
    val compacted: Boolean = false,
    val retentionMs: Long? = null
) {
    init {
        Naming.validateTopicName(topicName)
        require(partitionCount in 1..256) {
            "partitionCount must be in 1..256, was: $partitionCount"
        }
        require(retentionMs == null || retentionMs > 0) {
            "retentionMs must be > 0 when set"
        }
    }
}

sealed class TopicCreateResult {
    data class Created(val config: TopicConfig) : TopicCreateResult()
    data class AlreadyExists(val existingConfig: TopicConfig) : TopicCreateResult()
}
