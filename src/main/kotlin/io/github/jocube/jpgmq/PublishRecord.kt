package io.github.jocube.jpgmq

import java.nio.charset.CharacterCodingException
import java.sql.SQLException
import java.util.HexFormat
import java.util.concurrent.Future

public class Header(public val name: String, public val value: ByteArray)

public class PublishRecord @JvmOverloads constructor(
    public val topic: Topic,
    public val value: ByteArray?,
    public val key: ByteArray? = null,
    public val headers: List<Header> = emptyList(),
    public val partition: Int? = null,
)

public class PublishedRecord(public val topic: Topic, public val partition: Int, public val offset: Long) {
    override fun equals(other: Any?): Boolean = other is PublishedRecord &&
        topic == other.topic && partition == other.partition && offset == other.offset

    override fun hashCode(): Int = 31 * (31 * topic.hashCode() + partition) + offset.hashCode()
    override fun toString(): String = "PublishedRecord(${topic.config.name}, partition=$partition, offset=$offset)"
}

public enum class PublicationOutcome { NOT_COMMITTED, UNKNOWN }

public class PublicationException internal constructor(
    public val outcome: PublicationOutcome,
    cause: Throwable,
) : SQLException("$outcome. ${cause.message}", (cause as? SQLException)?.sqlState, cause)

/** A null pending result means admission was interrupted before any work was accepted. */
public class PublishInterruptedException internal constructor(
    public val pending: Future<List<PublishedRecord>>?,
) : InterruptedException(if (pending == null) "NOT_COMMITTED. Admission interrupted." else "Publication still pending.")

internal const val MIB = 1024 * 1024
internal const val MAX_RECORDS = 8192
internal const val MAX_CALL_BYTES = 16 * MIB

internal class Message(record: PublishRecord) {
    val topic = record.topic
    val partition = record.partition
    val key: ByteArray?
    val value: ByteArray?
    var headers: String?
        private set
    var bytes: Int
        private set

    init {
        if (topic.compacted) {
            require(record.key != null) { "Compacted topics require a non-null key." }
            require(partition == null) { "Compacted topics use the key to choose the partition. Omit partition." }
        }
        require(partition == null || partition in 0 until topic.config.partitions) { "Partition outside topic." }
        val payload = (record.key?.size ?: 0).toLong() + (record.value?.size ?: 0)
        val limit = topic.config.maxMessageBytes
        require(payload <= limit) { "Message exceeds $limit bytes." }
        headers = encodeHeaders(record.headers, limit - payload.toInt())
        bytes = payload.toInt() + (headers?.toByteArray()?.size ?: 0)
        require(bytes <= limit) { "Message with headers exceeds $limit bytes." }
        key = record.key?.copyOf()
        value = record.value?.copyOf()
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
