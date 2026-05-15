package io.jpgmq.consumer

import java.time.Instant

/**
 * A record consumed from a topic partition.
 *
 * Headers are sanitized: keys starting with "_otel_" are stripped before
 * exposure to application code. OTel trace context is extracted internally
 * by PartitionFetcher for span creation.
 *
 * @property topicName Topic the record belongs to.
 * @property partitionNum Partition index within the topic.
 * @property offset Monotonically increasing offset (may have gaps from rollbacks).
 * @property key Message key (null if producer sent without key).
 * @property value Message payload (null = tombstone on compacted topics).
 * @property headers User-defined metadata (no _otel_ prefix keys).
 * @property producedAt Server-side timestamp when the record was produced.
 */
data class ConsumerRecord(
    val topicName: String,
    val partitionNum: Int,
    val offset: Long,
    val key: ByteArray?,
    val value: ByteArray?,
    val headers: Map<String, String>,
    val producedAt: Instant
) {
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ConsumerRecord) return false
        return topicName == other.topicName &&
               partitionNum == other.partitionNum &&
               offset == other.offset &&
               key.contentEquals(other.key) &&
               value.contentEquals(other.value) &&
               headers == other.headers &&
               producedAt == other.producedAt
    }

    override fun hashCode(): Int {
        var result = topicName.hashCode()
        result = 31 * result + partitionNum
        result = 31 * result + offset.hashCode()
        result = 31 * result + (key?.contentHashCode() ?: 0)
        result = 31 * result + (value?.contentHashCode() ?: 0)
        result = 31 * result + headers.hashCode()
        result = 31 * result + producedAt.hashCode()
        return result
    }
}
