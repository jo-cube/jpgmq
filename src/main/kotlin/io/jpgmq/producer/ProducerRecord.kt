package io.jpgmq.producer

/**
 * A record to be produced to a topic.
 *
 * @property key Partition routing key. Non-null: deterministic Murmur3 routing.
 *              Null: random partition assignment.
 * @property value Message payload. Null = tombstone (triggers compaction on compacted topics).
 * @property headers User-defined string metadata. Keys starting with "_otel_" are RESERVED.
 *
 * @throws IllegalArgumentException if any header key starts with "_otel_" (fail-fast).
 */
data class ProducerRecord(
    val key: ByteArray? = null,
    val value: ByteArray?,
    val headers: Map<String, String> = emptyMap()
) {
    init {
        require(headers.keys.none { it.startsWith("_otel_") }) {
            "Header keys with '_otel_' prefix are reserved for trace context propagation"
        }
    }

    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ProducerRecord) return false
        return nullableContentEquals(key, other.key) &&
            nullableContentEquals(value, other.value) &&
            headers == other.headers
    }

    override fun hashCode(): Int {
        var result = key?.contentHashCode() ?: 0
        result = 31 * result + (value?.contentHashCode() ?: 0)
        result = 31 * result + headers.hashCode()
        return result
    }
}

private fun nullableContentEquals(a: ByteArray?, b: ByteArray?): Boolean {
    if (a === b) return true
    if (a == null || b == null) return false
    return a.contentEquals(b)
}
