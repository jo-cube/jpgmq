package io.github.jocube.jpgmq

import java.time.Duration

/** Key routing by Kafka's positive Murmur2 or unsigned Murmur3, modulo the partition count. */
public enum class Partitioner { MURMUR2, MURMUR3 }

/** History retained by cleanup. */
public enum class CleanupPolicy {
    /** Expire whole log segments by age. */
    DELETE,
    /** Keep the latest value per key and temporarily retain deletion markers. */
    COMPACT,
    /** Also age out retained values without emitting deletion events. */
    COMPACT_DELETE,
}

/** PostgreSQL storage for large fields. LZ4 requires server support. OFF permits out-of-line storage without compression. */
public enum class Compression { LZ4, OFF }

/**
 * Permanent definition. Names use 1–249 ASCII letters, digits, dots, underscores or hyphens except `.` and `..`.
 * The block runs on this thread. Invalid settings throw [IllegalArgumentException].
 */
public class TopicConfig @JvmOverloads constructor(
    public val name: String,
    public val partitions: Int,
    configure: Configure<Options> = Configure {},
) {
    /** Mutable defaults for the configuration block. Later changes do not affect the handle. */
    public class Options internal constructor() {
        /** Time to retain history on DELETE and COMPACT_DELETE. Ignored for COMPACT. */
        public var retention: Duration = Duration.ofDays(7)
        /** Choose age expiry, compaction by key or both. */
        public var cleanupPolicy: CleanupPolicy = CleanupPolicy.DELETE
        /** Minimum age before folding a row. */
        public var minCompactionLag: Duration = Duration.ZERO
        /** Age trigger to close even a quiet segment with data. */
        public var maxCompactionLag: Duration = Duration.ofDays(7)
        /** Fraction of pending messages among pending messages and retained keys that permits an early turn. */
        public var minCleanableDirtyRatio: Double = 0.5
        /** Time to preserve deletion markers after the cleaner observes them. */
        public var deleteRetention: Duration = Duration.ofDays(1)
        /** Hash for non-null keys without an explicit partition. */
        public var partitioner: Partitioner = Partitioner.MURMUR2
        /** Large-field storage policy for topic tables. */
        public var compression: Compression = Compression.LZ4
        /** Maximum bytes per record including key, value and encoded headers. Up to 4 MiB. */
        public var maxMessageBytes: Int = MIB
        /** Number of reusable storage slots per topic, from 3 to 32767. */
        public var segments: Int = 8
        /** Keep key fingerprints in the log index to accelerate SQL searches. */
        public var keyLookup: Boolean = true
    }

    /** Effective [Options.retention]. */
    public val retention: Duration
    /** Effective [Options.cleanupPolicy]. */
    public val cleanupPolicy: CleanupPolicy
    /** Effective [Options.minCompactionLag]. */
    public val minCompactionLag: Duration
    /** Effective [Options.maxCompactionLag]. */
    public val maxCompactionLag: Duration
    /** Effective [Options.minCleanableDirtyRatio]. */
    public val minCleanableDirtyRatio: Double
    /** Effective [Options.deleteRetention]. */
    public val deleteRetention: Duration
    /** Effective [Options.partitioner]. */
    public val partitioner: Partitioner
    /** Effective [Options.compression]. */
    public val compression: Compression
    /** Effective [Options.maxMessageBytes]. */
    public val maxMessageBytes: Int
    /** Effective [Options.segments]. */
    public val segments: Int
    /** Effective [Options.keyLookup]. */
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

/** A database-local topic. Use [Jpgmq.createTopic] or [Jpgmq.openTopic] on the same primary as your handles. */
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
