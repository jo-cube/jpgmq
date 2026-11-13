package io.github.jocube.jpgmq

import java.sql.Connection

public class BootstrapExpiredException internal constructor(
    public val group: String,
    partitions: Set<Int>,
) : IllegalStateException(
    "Bootstrap for group '$group' partitions ${partitions.sorted()} expired; stop the group's consumers, " +
        "clear/rebuild application state, and start a fresh Consumer.bootstrap. Expired bootstrap cannot be resumed or renewed.",
) {
    public val partitions: Set<Int> = java.util.Set.copyOf(partitions)
}

internal object BootstrapValidity {
    // Explicit renewal supports longer rebuilds without tying storage protection to heartbeats.
    const val MILLIS: Long = 3_600_000

    // Caller holds the topic compaction controller. A transaction that validated a prefix
    // pins its assignment rows until completion; skip those rows and KEEP their caps.
    fun expire(connection: Connection, topicId: Long): Int = connection.prepareStatement("""
        WITH expired AS MATERIALIZED (
            SELECT group_id,partition_id FROM jpgmq.group_assignments
            WHERE topic_id=? AND bootstrap_target IS NOT NULL AND NOT bootstrap_complete
              AND bootstrap_valid_until <= clock_timestamp()
            ORDER BY group_id,partition_id LIMIT 1000 FOR NO KEY UPDATE SKIP LOCKED
        )
        UPDATE jpgmq.group_assignments a SET bootstrap_valid_until=NULL FROM expired e
        WHERE a.group_id=e.group_id AND a.partition_id=e.partition_id
    """.trimIndent()).use { statement ->
        statement.setLong(1, topicId)
        statement.executeUpdate()
    }

    // Always a NEW statement after acquiring every requested assignment-row lock.
    fun requireValid(connection: Connection, groupId: Long, partitions: java.sql.Array) {
        connection.prepareStatement("""
            SELECT g.name,a.partition_id FROM jpgmq.group_assignments a
            JOIN jpgmq.consumer_groups g ON g.id=a.group_id
            WHERE a.group_id=? AND a.partition_id=ANY (?) AND a.bootstrap_target IS NOT NULL
              AND NOT a.bootstrap_complete AND
              (a.bootstrap_valid_until IS NULL OR a.bootstrap_valid_until <= clock_timestamp())
        """.trimIndent()).use { statement ->
            statement.setLong(1, groupId)
            statement.setArray(2, partitions)
            statement.executeQuery().use { rows ->
                var group = ""
                val expired = buildSet {
                    while (rows.next()) { group = rows.getString(1); add(rows.getInt(2)) }
                }
                if (expired.isNotEmpty()) throw BootstrapExpiredException(group, expired)
            }
        }
    }
}
