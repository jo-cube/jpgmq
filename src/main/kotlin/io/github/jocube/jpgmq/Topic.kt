package io.github.jocube.jpgmq

/**
 * A database-local topic with the settings seen at creation or open. Recreating the name gives it a new id.
 * Use [Jpgmq.createTopic] or [Jpgmq.openTopic] on the same primary as your handles.
 */
public class Topic internal constructor(
    public val id: Long,
    public val config: TopicConfig,
    internal val rowLimit: Int,
    internal val utf8: Boolean = true,
) {
    internal val compacted: Boolean get() = config.cleanupPolicy != CleanupPolicy.DELETE
    internal val slots: Int get() = config.segments
    internal val rowBytes: Int get() = maxOf(MIB, config.maxMessageBytes)

    override fun equals(other: Any?): Boolean = other is Topic && id == other.id && config.name == other.config.name

    override fun hashCode(): Int = id.hashCode()
    override fun toString(): String = "Topic(${config.name}, id=$id)"
}

// Leave room for page and tuple headers, alignment, index keys and the array header.
// Prints are non-null int4 values, including a zero placeholder for a null key.
internal fun rowLimit(blockSize: Int): Int = minOf(500, (blockSize / 3 - 160) / 4)
