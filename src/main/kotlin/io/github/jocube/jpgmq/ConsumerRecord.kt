package io.github.jocube.jpgmq

import java.time.Instant

/** A zero-based partition. Throws [IllegalArgumentException] outside the topic’s partition range. */
public class TopicPartition(public val topic: Topic, public val partition: Int) {
    init { require(partition in 0 until topic.config.partitions) { "Invalid partition $partition for $topic." } }
    override fun equals(other: Any?): Boolean = other is TopicPartition && topic == other.topic && partition == other.partition
    override fun hashCode(): Int = 31 * topic.hashCode() + partition
    override fun toString(): String = "${topic.config.name} partition $partition"
}

/**
 * One delivery with a partition-local [offset].
 * @property timestamp Database append time. For event time use the value or a header.
 * @property topicPartition Source partition. [topic] and [partition] expose its components.
 * @property key Original key bytes, possibly null on DELETE topics.
 * @property value Original bytes. Null on a compacted topic marks a deletion.
 */
public class ConsumerRecord internal constructor(
    public val topicPartition: TopicPartition,
    public val offset: Long,
    public val timestamp: Instant,
    public val key: ByteArray?,
    public val value: ByteArray?,
    internal val encodedHeaders: String?,
) {
    // Even equal wire values need separate arrays. Allocate nothing for an absent header.
    private val decoded = encodedHeaders?.let { lazy { decodeHeaders(it) } }
    /** Decoded on first access. Duplicate names retain their order. */
    public val headers: List<Header> get() = decoded?.value.orEmpty()
    public val topic: Topic get() = topicPartition.topic
    public val partition: Int get() = topicPartition.partition
}

/** Read-only poll result in delivery order. Keep the original batch as the acknowledgement token for its consumer. */
public class ConsumerBatch internal constructor(
    private val records: List<ConsumerRecord>,
    internal val token: Any,
    internal val ends: Map<TopicPartition, Delivery>,
    internal val starts: Map<TopicPartition, Long> = emptyMap(),
) : AbstractList<ConsumerRecord>(), RandomAccess {
    override val size: Int get() = records.size
    override fun get(index: Int): ConsumerRecord = records[index]
}

/** A message found by time. Seek to [offset] to continue from there. */
public class OffsetAndTimestamp(public val offset: Long, public val timestamp: Instant) {
    override fun equals(other: Any?): Boolean = other is OffsetAndTimestamp && offset == other.offset && timestamp == other.timestamp
    override fun hashCode(): Int = 31 * offset.hashCode() + timestamp.hashCode()
    override fun toString(): String = "OffsetAndTimestamp(offset=$offset, timestamp=$timestamp)"
}
