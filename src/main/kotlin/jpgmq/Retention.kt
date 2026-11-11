package jpgmq

import java.sql.Connection
import java.sql.Types
import javax.sql.DataSource

internal object Retention {
    // At most one window per invocation. No scheduling, retries, or caller-owned connection.
    @JvmSynthetic
    fun reclaim(dataSource: DataSource, topic: Topic): Boolean = dataSource.connection.use { guard ->
        require(guard.autoCommit) { "Retention requires clean independent auto-commit connections." }
        guard.autoCommit = false
        try {
            val window = publishFloor(guard, topic)
            guard.commit() // Replay invalidation is durable BEFORE any nontransactional DDL.
            if (window == null) return false
            val candidate = candidate(guard, topic)
            if (candidate?.window != window || candidate.state != "reclaiming") {
                guard.rollback() // Another maintainer completed this window or currently holds its row.
                return false
            }
            // Serialize cleanup on this window. Concurrent detach uses another connection;
            // FINALIZE must use this one because it waits for older snapshots, including ours.
            dataSource.connection.use { ddl ->
                require(ddl.autoCommit) { "Concurrent detach requires an auto-commit connection." }
                val parent = "jpgmq.topic_${topic.id}"
                val child = "${parent}_w$window"
                val pending = ddl.prepareStatement("""
                    SELECT inhdetachpending FROM pg_inherits
                    WHERE inhparent = to_regclass(?) AND inhrelid = to_regclass(?)
                """.trimIndent()).use { statement ->
                    statement.setString(1, parent)
                    statement.setString(2, child)
                    statement.executeQuery().use { rows -> if (rows.next()) rows.getBoolean(1) else null }
                }
                if (pending == true) {
                    guard.createStatement().use { it.execute("ALTER TABLE $parent DETACH PARTITION $child FINALIZE") }
                } else if (pending == false) {
                    ddl.createStatement().use { it.execute("ALTER TABLE $parent DETACH PARTITION $child CONCURRENTLY") }
                }
            }
            // Drop and completion metadata commit together; rollback preserves a detached table.
            guard.createStatement().use { it.execute("DROP TABLE IF EXISTS jpgmq.topic_${topic.id}_w$window") }
            guard.prepareStatement("UPDATE jpgmq.storage_windows SET state = 'reclaimed' WHERE topic_id = ? AND window_id = ? AND state = 'reclaiming'").use { statement ->
                statement.setLong(1, topic.id)
                statement.setLong(2, window)
                check(statement.executeUpdate() == 1) { "Missing reclaiming storage window." }
            }
            guard.commit()
            true
        } catch (error: Throwable) {
            try { guard.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            throw error
        }
    }

    // Staged in the caller's READ COMMITTED transaction. Exposed internally for explicit
    // recovery/validation; never detach until this transaction successfully commits.
    @JvmSynthetic
    fun publishFloor(connection: Connection, topic: Topic): Long? {
        require(!connection.autoCommit) { "Floor publication requires a caller-managed transaction." }
        connection.prepareStatement("""
            SELECT current_setting('transaction_isolation') FROM jpgmq.topics
            WHERE id = ? AND name = ? AND partition_count = ? AND compacted = ?
              AND retention_millis IS NOT DISTINCT FROM ?
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setString(2, topic.config.name)
            statement.setInt(3, topic.config.partitionCount)
            statement.setBoolean(4, topic.config.compacted)
            val retention = topic.config.retention?.toMillis()
            if (retention == null) statement.setNull(5, Types.BIGINT) else statement.setLong(5, retention)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Topic ${topic.id} is absent or its definition does not match this database." }
                require(rows.getString(1) == "read committed") { "Retention requires READ COMMITTED isolation." }
            }
        }
        if (topic.config.compacted || topic.config.retention == null) return null
        val candidate = candidate(connection, topic) ?: return null
        if (candidate.state == "reclaiming") return candidate.window
        if (!candidate.expired) return null
        connection.prepareStatement("""
            SELECT f.partition_id, f.next_offset, e.next_offset FROM jpgmq.replay_floors f
            JOIN jpgmq.window_partition_ends e USING (topic_id, partition_id)
            WHERE f.topic_id = ? AND e.window_id = ? ORDER BY f.partition_id FOR UPDATE OF f
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, candidate.window)
            statement.executeQuery().use { rows ->
                var count = 0
                while (rows.next()) {
                    check(rows.getLong(2) <= rows.getLong(3)) { "Sealed boundaries precede the replay floor." }
                    count++
                }
                check(count == topic.config.partitionCount) { "Incomplete sealed-window boundaries." }
            }
        }
        connection.prepareStatement("""
            UPDATE jpgmq.replay_floors f SET next_offset = e.next_offset
            FROM jpgmq.window_partition_ends e WHERE f.topic_id = ? AND e.window_id = ?
              AND e.topic_id = f.topic_id AND e.partition_id = f.partition_id AND f.next_offset < e.next_offset
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, candidate.window)
            statement.executeUpdate()
        }
        connection.prepareStatement("UPDATE jpgmq.storage_windows SET state = 'reclaiming' WHERE topic_id = ? AND window_id = ? AND state = 'sealed'").use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, candidate.window)
            check(statement.executeUpdate() == 1)
        }
        return candidate.window
    }

    private fun candidate(connection: Connection, topic: Topic): Candidate? = connection.prepareStatement("""
        SELECT window_id, state,
            extract(epoch FROM (clock_timestamp() - sealed_at)) * 1000 >= ?::bigint AS expired
        FROM jpgmq.storage_windows WHERE topic_id = ? AND state IN ('sealed', 'reclaiming') AND window_id = (
            SELECT window_id FROM jpgmq.storage_windows WHERE topic_id = ? AND state IN ('sealed', 'reclaiming')
            ORDER BY window_id LIMIT 1
        ) FOR UPDATE SKIP LOCKED
    """.trimIndent()).use { statement ->
        val retention = topic.config.retention?.toMillis()
        if (retention == null) statement.setNull(1, Types.BIGINT) else statement.setLong(1, retention)
        statement.setLong(2, topic.id)
        statement.setLong(3, topic.id)
        statement.executeQuery().use { rows -> if (rows.next()) Candidate(rows.getLong(1), rows.getString(2), rows.getBoolean(3)) else null }
    }

    private data class Candidate(val window: Long, val state: String, val expired: Boolean)
}
