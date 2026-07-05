package io.jpgmq.internal

/**
 * Generates database object names from topic name and partition number.
 * All generated names are deterministic and lowercase.
 */
object Naming {

    const val MAX_TOPIC_NAME_LENGTH = 40
    private val TOPIC_NAME_REGEX = Regex("^[a-z0-9_]+$")

    /**
     * Validates topic name matches [a-z0-9_]+.
     * @throws IllegalArgumentException if name is invalid
     */
    fun validateTopicName(name: String) {
        require(name.isNotEmpty()) { "Topic name must not be empty" }
        require(name.length <= MAX_TOPIC_NAME_LENGTH) {
            "Topic name must be at most $MAX_TOPIC_NAME_LENGTH characters"
        }
        require(TOPIC_NAME_REGEX.matches(name)) {
            "Topic name must match [a-z0-9_]+ but was: '$name'"
        }
    }

    /** Parent partitioned table: "topic_{name}" */
    fun topicTable(topicName: String): String = "topic_$topicName"

    /** Partition table: "topic_{name}_p{n}" */
    fun partitionTable(topicName: String, n: Int): String = "topic_${topicName}_p$n"

    /** Offset sequence: "topic_{name}_p{n}_offset_seq" */
    fun offsetSequence(topicName: String, n: Int): String = "topic_${topicName}_p${n}_offset_seq"

    /** BRIN index on offset: "topic_{name}_p{n}_offset_brin" */
    fun brinIndex(topicName: String, n: Int): String = "topic_${topicName}_p${n}_offset_brin"

    /** Key index (compacted): "topic_{name}_p{n}_key_idx" */
    fun keyIndex(topicName: String, n: Int): String = "topic_${topicName}_p${n}_key_idx"
}
