package io.github.jocube.jpgmq

import java.time.Duration

public enum class Partitioner { MURMUR2, MURMUR3 }

public enum class Compression { LZ4, OFF }

public data class TopicConfig @JvmOverloads constructor(
    public val name: String,
    public val partitions: Int,
    public val retention: Duration = Duration.ofDays(7),
    public val partitioner: Partitioner = Partitioner.MURMUR2,
    public val compression: Compression = Compression.LZ4,
    public val keyLookup: Boolean = true,
) {
    init {
        require(name.matches(Regex("[A-Za-z0-9._-]{1,249}")) && name != "." && name != "..") {
            "Use 1–249 ASCII letters, digits, dots, underscores or hyphens, excluding . and .."
        }
        require(partitions > 0) { "Partition count must be positive." }
        require(retention > Duration.ZERO && retention <= Duration.ofMillis(Long.MAX_VALUE) &&
            retention.nano % 1_000_000 == 0) { "Retention must fit in positive whole milliseconds." }
    }
}

@ConsistentCopyVisibility
public data class Topic internal constructor(
    public val id: Long,
    public val config: TopicConfig,
    internal val rowLimit: Int,
    internal val slots: Int,
)

// Leave room for page and tuple headers, alignment, index keys and the array header.
// Prints are non-null int4 values, including a zero placeholder for a null key.
internal fun rowLimit(blockSize: Int): Int = minOf(500, (blockSize / 3 - 160) / 4)
