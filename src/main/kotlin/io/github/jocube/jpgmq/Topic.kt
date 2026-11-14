package io.github.jocube.jpgmq

import java.time.Duration

public data class TopicConfig(
    public val name: String,
    public val partitionCount: Int,
    public val compacted: Boolean = false,
    public val retention: Duration? = null,
    public val compactionLag: Duration = Duration.ZERO,
    public val tombstoneRetention: Duration? = null,
) {
    init {
        require(topicNamePattern.matches(name) && name != "." && name != "..") {
            "Topic names must contain 1–249 ASCII letters, digits, '.', '_' or '-', excluding '.' and '..'."
        }
        require(partitionCount > 0) { "Partition count must be positive." }
        require(!compacted || retention == null) { "Use compactionLag and tombstoneRetention for compacted topics; retention is for plain topics." }
        require(compacted || (compactionLag == Duration.ZERO && tombstoneRetention == null)) { "Compaction settings require a compacted topic." }
        for ((label, duration) in listOf("Retention" to retention, "Tombstone retention" to tombstoneRetention)) {
            if (duration != null) requireDuration(label, duration, allowZero = false)
        }
        requireDuration("Compaction lag", compactionLag, allowZero = true)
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

private fun requireDuration(label: String, duration: Duration, allowZero: Boolean) {
    require((if (allowZero) duration >= Duration.ZERO else duration > Duration.ZERO) &&
        duration <= Duration.ofMillis(Long.MAX_VALUE) && duration.nano % 1_000_000 == 0) {
        "$label must be ${if (allowZero) "nonnegative" else "positive"} whole milliseconds representable as a Long."
    }
}
