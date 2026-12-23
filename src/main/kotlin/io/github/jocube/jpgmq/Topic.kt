package io.github.jocube.jpgmq

import java.time.Duration

public enum class Partitioner { MURMUR2, MURMUR3 }

public enum class CleanupPolicy { DELETE, COMPACT, COMPACT_DELETE }

public enum class Compression { LZ4, OFF }

public class TopicConfig @JvmOverloads constructor(
    public val name: String,
    public val partitions: Int,
    configure: Configure<Options> = Configure {},
) {
    public class Options internal constructor() {
        public var retention: Duration = Duration.ofDays(7)
        public var cleanupPolicy: CleanupPolicy = CleanupPolicy.DELETE
        public var minCompactionLag: Duration = Duration.ZERO
        public var maxCompactionLag: Duration = Duration.ofDays(7)
        public var minCleanableDirtyRatio: Double = 0.5
        public var deleteRetention: Duration = Duration.ofDays(1)
        public var partitioner: Partitioner = Partitioner.MURMUR2
        public var compression: Compression = Compression.LZ4
        public var maxMessageBytes: Int = MIB
        public var segments: Int = 8
        public var keyLookup: Boolean = true
    }

    public val retention: Duration
    public val cleanupPolicy: CleanupPolicy
    public val minCompactionLag: Duration
    public val maxCompactionLag: Duration
    public val minCleanableDirtyRatio: Double
    public val deleteRetention: Duration
    public val partitioner: Partitioner
    public val compression: Compression
    public val maxMessageBytes: Int
    public val segments: Int
    public val keyLookup: Boolean

    init {
        val options = configure.options(Options())
        retention = options.retention
        cleanupPolicy = options.cleanupPolicy
        minCompactionLag = options.minCompactionLag
        maxCompactionLag = options.maxCompactionLag
        minCleanableDirtyRatio = options.minCleanableDirtyRatio
        deleteRetention = options.deleteRetention
        partitioner = options.partitioner
        compression = options.compression
        keyLookup = options.keyLookup
        segments = options.segments
        maxMessageBytes = options.maxMessageBytes
        require(segments in 3..Short.MAX_VALUE) { "Use 3 to 32767 segments." }
        require(maxMessageBytes in 1..4 * MIB) { "Use 1 byte to 4 MiB per message." }
        require(name.matches(Regex("[A-Za-z0-9._-]{1,249}")) && name != "." && name != "..") {
            "Use 1–249 ASCII letters, digits, dots, underscores or hyphens, excluding . and .."
        }
        require(partitions > 0) { "Partition count must be positive." }
        fun duration(name: String, value: Duration, positive: Boolean) {
            val minimum = if (positive) Duration.ofMillis(1) else Duration.ZERO
            require(value >= minimum && value <= Duration.ofMillis(Long.MAX_VALUE) && value.nano % 1_000_000 == 0) {
                "$name must fit in whole milliseconds and be at least ${minimum.toMillis()} ms."
            }
        }
        duration("retention", retention, true)
        duration("minCompactionLag", minCompactionLag, false)
        duration("maxCompactionLag", maxCompactionLag, true)
        duration("deleteRetention", deleteRetention, false)
        require(minCompactionLag <= maxCompactionLag) { "minCompactionLag exceeds maxCompactionLag." }
        require(cleanupPolicy != CleanupPolicy.COMPACT_DELETE || minCompactionLag <= retention) {
            "minCompactionLag exceeds retention for COMPACT_DELETE."
        }
        require(minCleanableDirtyRatio in 0.0..1.0) { "minCleanableDirtyRatio must be between 0 and 1." }
    }

    override fun equals(other: Any?): Boolean = other is TopicConfig && name == other.name &&
        partitions == other.partitions && retention == other.retention && partitioner == other.partitioner &&
        cleanupPolicy == other.cleanupPolicy && minCompactionLag == other.minCompactionLag &&
        maxCompactionLag == other.maxCompactionLag && deleteRetention == other.deleteRetention &&
        minCleanableDirtyRatio == other.minCleanableDirtyRatio &&
        compression == other.compression && keyLookup == other.keyLookup &&
        maxMessageBytes == other.maxMessageBytes && segments == other.segments

    override fun hashCode(): Int = name.hashCode()
    override fun toString(): String = "TopicConfig($name, $partitions partitions, $retention, $partitioner, " +
        "$cleanupPolicy, minCompactionLag=$minCompactionLag, maxCompactionLag=$maxCompactionLag, " +
        "minCleanableDirtyRatio=$minCleanableDirtyRatio, deleteRetention=$deleteRetention, " +
        "$compression, keyLookup=$keyLookup, maxMessageBytes=$maxMessageBytes, segments=$segments)"
}

public class Topic internal constructor(
    public val id: Long,
    public val config: TopicConfig,
    internal val rowLimit: Int,
) {
    internal val compacted: Boolean get() = config.cleanupPolicy != CleanupPolicy.DELETE
    internal val slots: Int get() = config.segments
    internal val rowBytes: Int get() = maxOf(MIB, config.maxMessageBytes)

    override fun equals(other: Any?): Boolean = this === other ||
        other is Topic && id == other.id && config == other.config && rowLimit == other.rowLimit

    override fun hashCode(): Int = id.hashCode()
    override fun toString(): String = "Topic(${config.name}, id=$id)"
}

// Leave room for page and tuple headers, alignment, index keys and the array header.
// Prints are non-null int4 values, including a zero placeholder for a null key.
internal fun rowLimit(blockSize: Int): Int = minOf(500, (blockSize / 3 - 160) / 4)
