package io.github.jocube.jpgmq

import java.sql.Connection
import javax.sql.DataSource

internal object TombstoneExpiration {
    @JvmSynthetic
    fun expire(dataSource: DataSource, topic: Topic, partition: Int, maxRecords: Int = 1000): Int =
        Telemetry.measure("expire_tombstones", topic) { observation ->
            expireOwned(dataSource, topic, partition, maxRecords).also { observation?.work = it.toLong() }
        }

    private fun expireOwned(dataSource: DataSource, topic: Topic, partition: Int, maxRecords: Int): Int = dataSource.connection.useBorrowed { connection ->
        require(connection.autoCommit) { "Expiration requires clean auto-commit connections." }
        connection.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
        connection.autoCommit = false
        try { expire(connection, topic, partition, maxRecords).also { connection.commit() } }
        catch (error: Throwable) {
            try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            throw error
        }
    }

    // Caller commits removal and invalidity together. Lost replies are safe to inspect/retry:
    // there is no independent staged deletion or frontier publication to recover.
    @JvmSynthetic
    fun expire(connection: Connection, topic: Topic, partition: Int, maxRecords: Int = 1000): Int {
        require(topic.config.compacted && partition in 0 until topic.config.partitionCount) { "Expiration requires a compacted topic and valid partition." }
        require(maxRecords in 1..1000) { "maxRecords must be between 1 and 1000." }
        Compaction.lockController(connection, topic)
        BootstrapValidity.expire(connection, topic.id)
        val retention = topic.config.tombstoneRetention ?: return 0
        val protected = connection.prepareStatement("""
            SELECT EXISTS (SELECT 1 FROM jpgmq.group_assignments WHERE topic_id=? AND partition_id=?
                AND bootstrap_target IS NOT NULL AND NOT bootstrap_complete AND bootstrap_valid_until IS NOT NULL)
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id); statement.setInt(2, partition)
            statement.executeQuery().use { rows -> check(rows.next()); rows.getBoolean(1) }
        }
        if (protected) return 0
        // Same gate as polling/commits, after the controller and bounded invalidation pass.
        // No assignment locks are acquired after this gate: avoid progress -> gate inversion.
        val (boundary, frontier) = connection.prepareStatement("""
            SELECT r.deletion_offset,f.next_offset FROM jpgmq.replay_floors r
            JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)
            WHERE r.topic_id=? AND r.partition_id=? FOR UPDATE OF r
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id); statement.setInt(2, partition)
            statement.executeQuery().use { rows -> check(rows.next()); rows.getLong(1) to rows.getLong(2) }
        }
        val removed = connection.prepareStatement(expireTombstonesSql(topic.id)).use { statement ->
            statement.setInt(1, partition); statement.setInt(2, maxRecords); statement.setLong(3, retention.toMillis())
            statement.executeQuery().use { rows -> buildList { while (rows.next()) add(rows.getLong(1)) } }
        }
        if (removed.isEmpty()) return 0
        val next = maxOf(boundary, Math.incrementExact(removed.max()))
        check(next <= frontier) { "Deletion boundary exceeds the compaction frontier; roll back expiration." }
        if (next > boundary) connection.prepareStatement("""
            UPDATE jpgmq.replay_floors SET deletion_offset=? WHERE topic_id=? AND partition_id=?
        """.trimIndent()).use { statement ->
            statement.setLong(1, next); statement.setLong(2, topic.id); statement.setInt(3, partition)
            check(statement.executeUpdate() == 1)
        }
        return removed.size
    }
}

// The indexed oldest prefix bounds scanning too. Numeric age avoids timestamp/interval
// overflow for very large finite retention; a fresh statement follows all lock waits.
internal fun expireTombstonesSql(topicId: Long): String = """
    WITH candidates AS MATERIALIZED (
        SELECT partition_id,record_offset,appended_at FROM jpgmq.compacted_$topicId
        WHERE partition_id=? AND value IS NULL ORDER BY appended_at,record_offset LIMIT ?
    )
    DELETE FROM jpgmq.compacted_$topicId b USING candidates c
    WHERE b.partition_id=c.partition_id AND b.record_offset=c.record_offset
      AND extract(epoch FROM (statement_timestamp()-c.appended_at))*1000>=?
    RETURNING b.record_offset
""".trimIndent()
