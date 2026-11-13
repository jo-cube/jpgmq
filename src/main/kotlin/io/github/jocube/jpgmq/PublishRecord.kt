package io.github.jocube.jpgmq

import java.sql.SQLException

public data class Header(public val name: String, public val value: ByteArray) {
    override fun equals(other: Any?): Boolean =
        this === other || (other is Header && name == other.name && value.contentEquals(other.value))

    override fun hashCode(): Int = 31 * name.hashCode() + value.contentHashCode()
}

public data class PublishRecord(
    public val value: ByteArray?,
    public val key: ByteArray? = null,
    public val headers: List<Header> = emptyList(),
    public val partition: Int? = null,
) {
    override fun equals(other: Any?): Boolean =
        this === other || (other is PublishRecord && value.contentEquals(other.value) &&
            key.contentEquals(other.key) && headers == other.headers && partition == other.partition)

    override fun hashCode(): Int {
        var result = value.contentHashCode()
        result = 31 * result + key.contentHashCode()
        result = 31 * result + headers.hashCode()
        return 31 * result + (partition ?: 0)
    }
}

public data class PublishedRecord(public val topicId: Long, public val partition: Int, public val offset: Long)

public enum class PublicationOutcome {
    NOT_COMMITTED,
    UNKNOWN,
    COMMITTED,
}

public class PublicationException internal constructor(
    public val outcome: PublicationOutcome,
    public val records: List<PublishedRecord>,
    cause: Throwable,
) : SQLException(
    when (outcome) {
        PublicationOutcome.NOT_COMMITTED -> "Publication failed before commit; the batch was not committed."
        PublicationOutcome.UNKNOWN -> "Commit outcome is unknown; the batch may have committed. Do not blindly retry."
        PublicationOutcome.COMMITTED -> "Publication committed, but connection cleanup failed; records contains the committed results."
    },
    if (outcome == PublicationOutcome.UNKNOWN) "08007" else (cause as? SQLException)?.sqlState,
    cause,
)
