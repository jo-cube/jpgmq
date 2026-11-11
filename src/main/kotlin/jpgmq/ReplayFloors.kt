package jpgmq

import java.sql.Connection
import java.sql.PreparedStatement

public class RetentionGapException internal constructor(
    public val topicId: Long,
    public val partition: Int,
    public val nextOffset: Long,
    public val replayFloor: Long,
    public val group: String? = null,
    public val committedOffset: Long? = null,
) : IllegalStateException(
    "Topic $topicId${group?.let { " group '$it'" } ?: ""} partition $partition cursor $nextOffset is below replay floor $replayFloor; " +
        "history has expired. Explicitly reset group progress to EARLIEST or LATEST after stopping affected consumers, then create a new consumer.",
) {
    // At a public poll boundary there is no uncommitted delivery: one outstanding batch
    // must be committed before polling again. Its starting cursor is durable progress.
    @JvmSynthetic
    internal fun forGroup(name: String): RetentionGapException =
        RetentionGapException(topicId, partition, nextOffset, replayFloor, name, nextOffset).also { it.initCause(this) }
}

internal object ReplayFloors {
    @JvmSynthetic
    fun forTopic(connection: Connection, topicId: Long, positions: Map<Int, Long>, track: (PreparedStatement?) -> Unit) =
        lock(connection, "?", topicId, positions, track)

    @JvmSynthetic
    fun forGroup(connection: Connection, groupId: Long, positions: Map<Int, Long?>) =
        lock(connection, "(SELECT topic_id FROM jpgmq.consumer_groups WHERE id = ?)", groupId, positions) {}

    private fun lock(connection: Connection, topic: String, id: Long, positions: Map<Int, Long?>, track: (PreparedStatement?) -> Unit) {
        require(!connection.autoCommit) { "Replay validation requires a caller-managed transaction." }
        val partitions = connection.createArrayOf("integer", positions.keys.sorted().toTypedArray())
        try {
            connection.prepareStatement("""
                SELECT topic_id, partition_id, next_offset, current_setting('transaction_isolation')
                FROM jpgmq.replay_floors WHERE topic_id = $topic AND partition_id = ANY (?)
                ORDER BY partition_id FOR SHARE
            """.trimIndent()).use { statement ->
                statement.queryTimeout = 5
                statement.setLong(1, id)
                statement.setArray(2, partitions)
                try {
                    track(statement)
                    statement.executeQuery().use { rows ->
                        var count = 0
                        while (rows.next()) {
                            require(rows.getString(4) == "read committed") { "Replay validation requires READ COMMITTED isolation." }
                            val partition = rows.getInt(2)
                            val floor = rows.getLong(3)
                            val position = positions.getValue(partition)
                            if (position != null && position < floor) {
                                throw RetentionGapException(rows.getLong(1), partition, position, floor)
                            }
                            count++
                        }
                        check(count == positions.size) { "Incomplete replay-floor metadata." }
                    }
                } finally { track(null) }
            }
        } finally {
            partitions.free()
        }
    }
}
