package io.github.jocube.jpgmq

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

public class DeletionHistoryGapException internal constructor(
    public val topicId: Long,
    public val partition: Int,
    public val nextOffset: Long,
    public val deletionBoundary: Long,
    public val group: String? = null,
    public val committedOffset: Long? = null,
) : IllegalStateException(
    "Topic $topicId${group?.let { " group '$it'" } ?: ""} partition $partition cursor $nextOffset is below deletion-history boundary $deletionBoundary; " +
        "required tombstones expired. Stop consumers, clear/rebuild application state, and start Consumer.bootstrap. " +
        "An EARLIEST reset alone cannot repair materialized state; LATEST reset deliberately skips history.",
) {
    @JvmSynthetic
    internal fun forGroup(name: String): DeletionHistoryGapException =
        DeletionHistoryGapException(topicId, partition, nextOffset, deletionBoundary, name, nextOffset).also { it.initCause(this) }
}

internal object ReplayFloors {
    @JvmSynthetic
    fun forTopic(connection: Connection, topicId: Long, positions: Map<Int, Long>, track: (PreparedStatement?) -> Unit) =
        lock(connection, "?", topicId, positions, track)

    @JvmSynthetic
    fun forGroup(connection: Connection, groupId: Long, positions: Map<Int, Long?>, track: (PreparedStatement?) -> Unit = {}) =
        lock(connection, "(SELECT topic_id FROM jpgmq.consumer_groups WHERE id = ?)", groupId, positions, track, groupId)

    private fun lock(connection: Connection, topic: String, id: Long, positions: Map<Int, Long?>, track: (PreparedStatement?) -> Unit, groupId: Long? = null) {
        require(!connection.autoCommit) { "Replay validation requires a caller-managed transaction." }
        val partitions = connection.createArrayOf("integer", positions.keys.sorted().toTypedArray())
        try {
            connection.prepareStatement("""
                SELECT f.topic_id, f.partition_id, f.next_offset, current_setting('transaction_isolation'), f.deletion_offset,
                    ${if (groupId == null) "NULL::bigint" else """(SELECT a.bootstrap_deletion_offset FROM jpgmq.group_assignments a
                        WHERE a.group_id=? AND a.topic_id=f.topic_id AND a.partition_id=f.partition_id
                          AND a.bootstrap_target IS NOT NULL AND NOT a.bootstrap_complete AND a.bootstrap_valid_until IS NOT NULL)"""} AS qualification
                FROM jpgmq.replay_floors f WHERE f.topic_id = $topic AND f.partition_id = ANY (?)
                ORDER BY f.partition_id FOR SHARE OF f
            """.trimIndent()).use { statement ->
                statement.queryTimeout = 5
                var index = 1
                if (groupId != null) statement.setLong(index++, groupId)
                statement.setLong(index++, id)
                statement.setArray(index, partitions)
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
                            val history = rows.getLong(5)
                            val qualification = rows.getLong(6)
                            val qualified = !rows.wasNull() && qualification == history
                            if (position != null && position < history && !qualified) {
                                throw DeletionHistoryGapException(rows.getLong(1), partition, position, history)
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
