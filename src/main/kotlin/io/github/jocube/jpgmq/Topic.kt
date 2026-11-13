package io.github.jocube.jpgmq

import java.time.Duration

public data class TopicConfig(
    public val name: String,
    public val partitionCount: Int,
    public val compacted: Boolean = false,
    public val retention: Duration? = null,
) {
    init {
        require(topicNamePattern.matches(name) && name != "." && name != "..") {
            "Topic names must contain 1–249 ASCII letters, digits, '.', '_' or '-', excluding '.' and '..'."
        }
        require(partitionCount > 0) { "Partition count must be positive." }
        if (retention != null) {
            require(retention > Duration.ZERO && retention <= Duration.ofMillis(Long.MAX_VALUE)) {
                "Retention must be positive and representable in milliseconds as a Long, or null for unlimited."
            }
            require(retention.nano % 1_000_000 == 0) { "Retention must be a whole number of milliseconds." }
        }
    }
}

@ConsistentCopyVisibility
public data class Topic internal constructor(
    public val id: Long,
    public val config: TopicConfig,
)

internal data class TopicPartition(val topicId: Long, val partition: Int) {
    init {
        require(topicId > 0) { "Topic identity must be positive." }
        require(partition >= 0) { "Partition must be nonnegative." }
    }
}

private val topicNamePattern = Regex("[A-Za-z0-9._-]{1,249}")
