package io.github.jocube.jpgmq

import java.sql.Connection

internal object WindowMetadata {
    // Retain the predecessor's ends for idle rotation detection, and the current job's
    // window/candidates for recovery. A reclaimed window cannot be a new job's input.
    val eligibleSql = """
        obsolete.topic_id=t.id AND obsolete.state='reclaimed' AND obsolete.window_id<t.active_window-1
        AND NOT EXISTS(SELECT 1 FROM jpgmq.compaction_state s WHERE s.topic_id=t.id AND s.window_id=obsolete.window_id)
        AND NOT EXISTS(SELECT 1 FROM jpgmq.compaction_candidates c WHERE c.topic_id=t.id AND c.window_id=obsolete.window_id)
    """.trimIndent()

    // One window and at most 1,000 boundary rows per caller-owned transaction. Partial
    // cleanup is safe: only obsolete reclaimed windows can have their ends removed.
    fun prune(connection: Connection, topic: Topic): Int {
        require(!connection.autoCommit && connection.transactionIsolation==Connection.TRANSACTION_READ_COMMITTED)
        val window=connection.prepareStatement("""
            SELECT obsolete.window_id FROM jpgmq.storage_windows obsolete
            JOIN jpgmq.topics t ON t.id=obsolete.topic_id WHERE t.id=? AND $eligibleSql
            ORDER BY obsolete.window_id LIMIT 1 FOR UPDATE OF obsolete SKIP LOCKED
        """.trimIndent()).use { statement ->
            statement.setLong(1,topic.id)
            statement.executeQuery().use { rows -> if(rows.next())rows.getLong(1) else return 0 }
        }
        val boundaries=connection.prepareStatement("""
            WITH batch AS (
                SELECT partition_id FROM jpgmq.window_partition_ends WHERE topic_id=? AND window_id=?
                ORDER BY partition_id LIMIT 1000
            ) DELETE FROM jpgmq.window_partition_ends e USING batch b
              WHERE e.topic_id=? AND e.window_id=? AND e.partition_id=b.partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1,topic.id);statement.setLong(2,window)
            statement.setLong(3,topic.id);statement.setLong(4,window)
            statement.executeUpdate()
        }
        val windows=connection.prepareStatement("""
            DELETE FROM jpgmq.storage_windows WHERE topic_id=? AND window_id=?
              AND NOT EXISTS(SELECT 1 FROM jpgmq.window_partition_ends WHERE topic_id=? AND window_id=?)
        """.trimIndent()).use { statement ->
            statement.setLong(1,topic.id);statement.setLong(2,window)
            statement.setLong(3,topic.id);statement.setLong(4,window)
            statement.executeUpdate()
        }
        return boundaries+windows
    }
}
