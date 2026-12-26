package io.github.jocube.jpgmq

/** Location of a stored message. A caller-owned transaction must commit before this becomes durable. */
public class PublishedRecord internal constructor(public val topic: Topic, public val partition: Int, public val offset: Long) {
    override fun equals(other: Any?): Boolean = other is PublishedRecord &&
        topic == other.topic && partition == other.partition && offset == other.offset

    override fun hashCode(): Int = 31 * (31 * topic.hashCode() + partition) + offset.hashCode()
    override fun toString(): String = "PublishedRecord(${topic.config.name}, partition=$partition, offset=$offset)"
}
