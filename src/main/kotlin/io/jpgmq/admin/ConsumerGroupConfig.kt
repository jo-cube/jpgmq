package io.jpgmq.admin

/**
 * Configuration for consumer group creation.
 */
data class ConsumerGroupConfig(
    val groupId: String,
    val topicName: String,
    val initialOffset: InitialOffset = InitialOffset.LATEST,
    val rebalanceDelayMs: Int = 500
)

/**
 * Offset initialization policy for consumer groups.
 */
enum class InitialOffset { EARLIEST, LATEST }

/**
 * Result of consumer group creation — either newly created or already existing.
 */
sealed class ConsumerGroupCreateResult {
    data class Created(val config: ConsumerGroupConfig) : ConsumerGroupCreateResult()
    data class AlreadyExists(val existingConfig: ConsumerGroupConfig) : ConsumerGroupCreateResult()
}
