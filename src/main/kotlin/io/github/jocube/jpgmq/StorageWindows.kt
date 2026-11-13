package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.Types

internal object StorageWindows {
    // Commit provisioning separately from activation: parent ATTACH permits ordinary reads/writes,
    // and neither the new table's DDL nor its indexes belong under the publisher's topic-row gate.
    @JvmSynthetic
    fun provision(connection: Connection, topic: Topic, window: Long): Boolean {
        requireWindow(window)
        val active = activeWindow(connection, topic, lock = false)
        require(window <= active || window - 1 == active) { "Provision only the next storage window." }
        if (window <= active) return false
        val created = connection.prepareStatement("""
            INSERT INTO jpgmq.storage_windows (topic_id, window_id, state, activated_at)
            VALUES (?, ?, 'prepared', NULL) ON CONFLICT (topic_id, window_id) DO NOTHING
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, window)
            statement.executeUpdate() == 1
        }
        if (!created) return false
        // This metadata insertion serializes competing provisioners; DDL and metadata roll back together.
        val parent = "jpgmq.topic_${topic.id}"
        val child = "${parent}_w$window"
        connection.createStatement().use { statement ->
            statement.execute("""
                CREATE TABLE $child (
                    LIKE $parent INCLUDING DEFAULTS INCLUDING CONSTRAINTS INCLUDING INDEXES,
                    CHECK (window_id >= $window AND window_id < ${window + 1})
                )
            """.trimIndent())
            statement.execute("ALTER TABLE $parent ATTACH PARTITION $child FOR VALUES FROM ($window) TO (${window + 1})")
        }
        return true
    }

    // An explicit target makes retries idempotent even after another rotation has completed.
    // Caller owns commit/rollback and must end the transaction promptly after activation.
    @JvmSynthetic
    fun activate(connection: Connection, topic: Topic, window: Long): Boolean {
        requireWindow(window)
        val active = activeWindow(connection, topic, lock = true)
        if (window <= active) return false
        require(window - 1 == active) { "Activate only the next storage window." }
        connection.prepareStatement("SELECT state FROM jpgmq.storage_windows WHERE topic_id = ? AND window_id = ?").use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, window)
            statement.executeQuery().use { rows ->
                require(rows.next() && rows.getString(1) == "prepared") { "Storage window $window has not been provisioned and committed." }
            }
        }
        // A NEW READ COMMITTED statement after the topic lock wait sees all earlier publishers'
        // committed heads. The conflicting topic lock excludes publishers until our commit.
        connection.prepareStatement("""
            INSERT INTO jpgmq.window_partition_ends (topic_id, window_id, partition_id, next_offset)
            SELECT topic_id, ?, partition_id, next_offset FROM jpgmq.partition_offsets
            WHERE topic_id = ? ORDER BY partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1, active)
            statement.setLong(2, topic.id)
            check(statement.executeUpdate() == topic.config.partitionCount) { "Incomplete topic partition metadata." }
        }
        connection.prepareStatement("""
            UPDATE jpgmq.storage_windows SET state = 'sealed', sealed_at = clock_timestamp()
            WHERE topic_id = ? AND window_id = ? AND state = 'active'
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, active)
            check(statement.executeUpdate() == 1) { "Missing active storage window." }
        }
        connection.prepareStatement("""
            UPDATE jpgmq.storage_windows SET state = 'active', activated_at = clock_timestamp()
            WHERE topic_id = ? AND window_id = ? AND state = 'prepared'
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, window)
            check(statement.executeUpdate() == 1) { "Missing prepared storage window." }
        }
        connection.prepareStatement("UPDATE jpgmq.topics SET active_window = ? WHERE id = ?").use { statement ->
            statement.setLong(1, window)
            statement.setLong(2, topic.id)
            check(statement.executeUpdate() == 1)
        }
        return true
    }

    private fun activeWindow(connection: Connection, topic: Topic, lock: Boolean): Long {
        require(!connection.autoCommit) { "Window management requires a caller-managed transaction (autoCommit=false)." }
        return connection.prepareStatement("""
            SELECT active_window, current_setting('transaction_isolation') FROM jpgmq.topics
            WHERE id = ? AND name = ? AND partition_count = ? AND compacted = ?
                AND retention_millis IS NOT DISTINCT FROM ?
                AND compaction_lag_millis = ? AND tombstone_retention_millis IS NOT DISTINCT FROM ? ${if (lock) "FOR NO KEY UPDATE" else ""}
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setString(2, topic.config.name)
            statement.setInt(3, topic.config.partitionCount)
            statement.setBoolean(4, topic.config.compacted)
            val retention = topic.config.retention?.toMillis()
            if (retention == null) statement.setNull(5, Types.BIGINT) else statement.setLong(5, retention)
            statement.setLong(6, topic.config.compactionLag.toMillis())
            statement.setObject(7, topic.config.tombstoneRetention?.toMillis(), java.sql.Types.BIGINT)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Topic ${topic.id} is absent or its definition does not match this database." }
                require(rows.getString(2) == "read committed") { "Window management requires READ COMMITTED isolation." }
                rows.getLong(1)
            }
        }
    }

    private fun requireWindow(window: Long) {
        require(window in 1 until Long.MAX_VALUE) { "Rotation targets must be between 1 and Long.MAX_VALUE - 1." }
    }
}
