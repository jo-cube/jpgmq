package io.github.jocube.jpgmq

/**
 * Input for [Publisher.publish] or [Publisher.send]. Keep the arrays and list stable during the call.
 * A null value deletes a compacted key. Compacted topics require a key and forbid an explicit partition.
 * Validation occurs on publication. A rejected record fails the entire call.
 * @property topic Destination on the same primary.
 * @property key Routing bytes. Null keys share one partition per batch unless explicitly routed.
 * @property value Message body, possibly null.
 * @property headers Ordered metadata. Repeated names are allowed.
 * @property partition Optional zero-based override on DELETE topics.
 */
public class PublishRecord @JvmOverloads constructor(
    public val topic: Topic,
    public val key: ByteArray?,
    public val value: ByteArray?,
    public val headers: List<Header> = emptyList(),
    public val partition: Int? = null,
) {
    public constructor(topic: Topic, value: ByteArray?) : this(topic, null, value)
}

internal const val MIB = 1024 * 1024
internal const val MAX_RECORDS = 8192
internal const val MAX_CALL_BYTES = 16 * MIB

internal class Message(record: PublishRecord) {
    val topic = record.topic
    val partition: Int?
    val key: ByteArray?
    val value: ByteArray?
    var headers: String?
        private set
    var bytes: Int
        private set

    init {
        val explicit = record.partition
        if (topic.compacted) {
            require(record.key != null) { "Compacted topics require a non-null key." }
            require(explicit == null) { "Compacted topics use the key to choose the partition. Omit partition." }
        }
        require(explicit == null || explicit in 0 until topic.config.partitions) { "Partition outside topic." }
        val payload = (record.key?.size ?: 0).toLong() + (record.value?.size ?: 0)
        val limit = topic.config.maxMessageBytes
        require(payload <= limit) { "Message exceeds $limit bytes." }
        headers = encodeHeaders(record.headers, limit - payload.toInt())
        bytes = payload.toInt() + (headers?.toByteArray()?.size ?: 0)
        require(bytes <= limit) { "Message with headers exceeds $limit bytes." }
        key = record.key?.copyOf()
        value = record.value?.copyOf()
        // Only a keyless message without an override needs a batch decision.
        val config = topic.config
        partition = explicit ?: when {
            key == null -> null
            config.partitioner == Partitioner.MURMUR2 -> (murmur2(key) and Int.MAX_VALUE) % config.partitions
            else -> (murmur3(key).toUInt() % config.partitions.toUInt()).toInt()
        }
    }

    /** Returns the added bytes. A message that is full or would exceed [room] stays as it is. */
    fun attach(trace: TraceHeaders, room: Int): Int {
        val cost = trace.cost(headers)
        if (cost > minOf(room, topic.config.maxMessageBytes - bytes)) return 0
        headers = trace.join(headers)
        bytes += cost
        return cost
    }

    fun detach(trace: TraceHeaders, cost: Int) {
        headers = trace.remove(checkNotNull(headers))
        bytes -= cost
    }
}
