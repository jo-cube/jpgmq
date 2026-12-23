package io.github.jocube.jpgmq

import java.time.Duration

public enum class Partitioner { MURMUR2, MURMUR3 }

public enum class Compression { LZ4, OFF }

public class TopicConfig @JvmOverloads constructor(
    public val name: String,
    public val partitions: Int,
    configure: Configure<Options> = Configure {},
) {
    public class Options internal constructor() {
        public var retention: Duration = Duration.ofDays(7)
        public var partitioner: Partitioner = Partitioner.MURMUR2
        public var compression: Compression = Compression.LZ4
        public var keyLookup: Boolean = true
    }

    public val retention: Duration
    public val partitioner: Partitioner
    public val compression: Compression
    public val keyLookup: Boolean

    init {
        val options = configure.options(Options())
        retention = options.retention
        partitioner = options.partitioner
        compression = options.compression
        keyLookup = options.keyLookup
        require(name.matches(Regex("[A-Za-z0-9._-]{1,249}")) && name != "." && name != "..") {
            "Use 1–249 ASCII letters, digits, dots, underscores or hyphens, excluding . and .."
        }
        require(partitions > 0) { "Partition count must be positive." }
        require(retention > Duration.ZERO && retention <= Duration.ofMillis(Long.MAX_VALUE) &&
            retention.nano % 1_000_000 == 0) { "Retention must fit in positive whole milliseconds." }
    }

    override fun equals(other: Any?): Boolean = other is TopicConfig && name == other.name &&
        partitions == other.partitions && retention == other.retention && partitioner == other.partitioner &&
        compression == other.compression && keyLookup == other.keyLookup

    override fun hashCode(): Int = name.hashCode()
    override fun toString(): String = "TopicConfig($name, $partitions partitions, $retention, $partitioner, " +
        "$compression, keyLookup=$keyLookup)"
}

public class Topic internal constructor(
    public val id: Long,
    public val config: TopicConfig,
    internal val rowLimit: Int,
    internal val slots: Int,
) {
    override fun equals(other: Any?): Boolean = this === other ||
        other is Topic && id == other.id && config == other.config && rowLimit == other.rowLimit && slots == other.slots

    override fun hashCode(): Int = id.hashCode()
}

// Leave room for page and tuple headers, alignment, index keys and the array header.
// Prints are non-null int4 values, including a zero placeholder for a null key.
internal fun rowLimit(blockSize: Int): Int = minOf(500, (blockSize / 3 - 160) / 4)
