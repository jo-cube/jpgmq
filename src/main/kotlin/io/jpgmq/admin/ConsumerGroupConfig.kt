package io.jpgmq.admin

data class ConsumerGroupConfig(
    val groupId: String,
    val topicName: String,
    val initialOffset: InitialOffset = InitialOffset.LATEST,
    val rebalanceDelayMs: Int = 500
) {
    init {
        require(groupId.isNotBlank()) { "groupId must not be blank" }
        require(topicName.isNotBlank()) { "topicName must not be blank" }
        require(rebalanceDelayMs >= 0) { "rebalanceDelayMs must be >= 0" }
    }
}

enum class InitialOffset { EARLIEST, LATEST }

sealed class ConsumerGroupCreateResult {
    data class Created(val config: ConsumerGroupConfig) : ConsumerGroupCreateResult()
    data class AlreadyExists(val existingConfig: ConsumerGroupConfig) : ConsumerGroupCreateResult()
}
