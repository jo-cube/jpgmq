package io.github.jocube.jpgmq

import java.nio.charset.CharacterCodingException
import java.sql.SQLException
import java.util.HexFormat
import java.util.concurrent.Future

/** One ordered header. Names can repeat. Values are binary. The publisher copies them at admission. */
public class Header(public val name: String, public val value: ByteArray)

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

/** Location of a stored message. A caller-owned transaction must commit before this becomes durable. */
public class PublishedRecord internal constructor(public val topic: Topic, public val partition: Int, public val offset: Long) {
    override fun equals(other: Any?): Boolean = other is PublishedRecord &&
        topic == other.topic && partition == other.partition && offset == other.offset

    override fun hashCode(): Int = 31 * (31 * topic.hashCode() + partition) + offset.hashCode()
    override fun toString(): String = "PublishedRecord(${topic.config.name}, partition=$partition, offset=$offset)"
}

/** What a failed publication or position write can prove. Neither result authorizes an automatic retry. */
public enum class WriteOutcome {
    /** No commit by this operation. Correct the cause before retrying. Roll back caller transactions. */
    NOT_COMMITTED,
    /** A commit is possible. Check durable application state before repeating work. */
    UNKNOWN,
}

/** Publication failed. Inspect [outcome] before retrying and [cause] for the underlying failure. */
public class PublicationException internal constructor(
    /** What the publisher could establish about storage. */
    public val outcome: WriteOutcome,
    cause: Throwable,
) : SQLException("${cause.diagnostic()} [$outcome]" + when {
    outcome == WriteOutcome.UNKNOWN -> " Check durable state before retrying. A retry may duplicate messages."
    cause is OutOfMemoryError -> " Publication ran out of memory before commit. Check heap and outstanding calls."
    else -> ""
}, (cause as? SQLException)?.sqlState, cause)

/** The calling thread was interrupted during admission or while awaiting an immediate publication. */
public class PublishInterruptedException internal constructor(
    /** Eventual result if accepted. Null means no work was admitted. Cancellation cannot stop the write. */
    public val pending: Future<List<PublishedRecord>>?,
) : InterruptedException(if (pending == null) "NOT_COMMITTED. Admission interrupted." else "Publication still pending. Check the pending result before retrying.")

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

// JSON pairs retain duplicates and order. PostgreSQL json preserves escaped NUL in names.
internal fun encodeHeaders(headers: List<Header>, remaining: Int): String? {
    if (headers.isEmpty()) return null
    val hex = HexFormat.of()
    return buildString {
        fun string(text: String) {
            append('"')
            for (c in text) {
                when {
                    c == '"' || c == '\\' -> append('\\').append(c)
                    c < ' ' -> append("\\u").append(hex.toHexDigits(c))
                    else -> append(c)
                }
            }
            append('"')
        }
        append('[')
        for ((index, header) in headers.withIndex()) {
            val value = header.value
            require(length + header.name.length.toLong() + value.size <= remaining) { "Headers exceed message limit." }
            require(Charsets.UTF_8.newEncoder().canEncode(header.name)) { "Invalid UTF-8 header name." }
            if (index > 0) append(',')
            append('[')
            string(header.name)
            append(',')
            val text = try {
                value.decodeToString(throwOnInvalidSequence = true)
            } catch (_: CharacterCodingException) { null }
            if (text != null && '\u0000' !in text) string(text)
            else append("{\"hex\":\"").append(hex.formatHex(value)).append("\"}")
            append(']')
        }
        append(']')
        require(length <= remaining) { "Headers exceed message limit." }
    }
}
