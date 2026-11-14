package io.github.jocube.jpgmq

import java.sql.Connection
import javax.sql.DataSource

internal data class CompactionJob(
    val topicId: Long,
    val id: Long,
    val window: Long,
    val partition: Int,
    val startOffset: Long,
    val endOffset: Long,
    val targetOffset: Long,
    val sourceRecords: Int,
    val sourceBytes: Long,
    val keys: Int,
)

// Covered source windows can be reclaimed. F is not a replay-validity boundary.
internal object Compaction {
    @JvmSynthetic
    fun compact(dataSource: DataSource, topic: Topic): CompactionJob? {
        return Telemetry.measure("compact", topic) { observation ->
            compactRange(dataSource, topic).also { job ->
                if (job != null) observation?.let { it.records = job.sourceRecords; it.bytes = job.sourceBytes; it.work = job.keys.toLong() }
            }
        }
    }

    private fun compactRange(dataSource: DataSource, topic: Topic): CompactionJob? {
        val job = prepare(dataSource, topic) ?: return null
        return transaction(dataSource) { if (publish(it, topic, job)) job else null }
    }

    @JvmSynthetic
    fun prepare(dataSource: DataSource, topic: Topic): CompactionJob? {
        require(topic.config.compacted) { "Compaction requires a compacted topic." }
        val pending = transaction(dataSource) { claim(it, topic) } ?: return null
        pending.ready?.let { return it }
        // The claimed sealed input is immutable. No control/frontier/window lock is held
        // while sizing and sorting keys; competing preparers compute the same delta.
        val delta = dataSource.connection.useBorrowed { connection ->
            require(connection.autoCommit) { "Compaction requires clean auto-commit connections." }
            connection.prepareStatement(prepareSql(topic.id, pending.window)).use { statement ->
                statement.setInt(1, pending.partition)
                statement.setLong(2, pending.start)
                statement.setLong(3, pending.end)
                statement.setInt(4, pending.partition)
                statement.setLong(5, pending.end)
                statement.executeQuery().use { rows ->
                    check(rows.next())
                    val offsets = rows.getArray(4)
                    try {
                        Delta(rows.getLong(1), rows.getInt(2), rows.getLong(3), (offsets.array as Array<*>).map { (it as Number).toLong() })
                    } finally { offsets.free() }
                }
            }
        }
        return transaction(dataSource) { connection ->
            val current = lockState(connection, topic)
            if (current.id != pending.id) return@transaction null // A later job fences this preparer.
            current.ready?.let { return@transaction it }
            check(current == pending) { "Compaction source changed during preparation." }
            connection.prepareStatement("""
                INSERT INTO jpgmq.compaction_candidates (topic_id, job_id, partition_id, record_offset, window_id)
                SELECT ?, ?, ?, record_offset, ? FROM unnest(?::bigint[]) AS record_offset
            """.trimIndent()).use { statement ->
                statement.setLong(1, topic.id)
                statement.setLong(2, pending.id)
                statement.setInt(3, pending.partition)
                statement.setLong(4, pending.window)
                val offsets = connection.createArrayOf("bigint", delta.offsets.toTypedArray())
                try { statement.setArray(5, offsets); check(statement.executeUpdate() == delta.offsets.size) }
                finally { offsets.free() }
            }
            connection.prepareStatement("""
                UPDATE jpgmq.compaction_state SET status='ready', target_offset=?, source_records=?, source_bytes=?, winner_count=?
                WHERE topic_id=?
            """.trimIndent()).use { statement ->
                statement.setLong(1, delta.target)
                statement.setInt(2, delta.records)
                statement.setLong(3, delta.bytes)
                statement.setInt(4, delta.offsets.size)
                statement.setLong(5, topic.id)
                check(statement.executeUpdate() == 1)
            }
            CompactionJob(topic.id, pending.id, pending.window, pending.partition, pending.start, pending.end,
                delta.target, delta.records, delta.bytes, delta.offsets.size)
        }
    }

    // Caller commits base replacement and F together. Never use a separate frontier publication.
    // Retrying this identity after an ambiguous commit is safe, including after later jobs.
    @JvmSynthetic
    fun publish(connection: Connection, topic: Topic, job: CompactionJob): Boolean {
        require(job.topicId == topic.id && topic.config.compacted) { "Compaction job/topic mismatch." }
        val state = lockState(connection, topic)
        require(job.id <= state.id) { "Unknown compaction job." }
        if (job.id < state.id || state.status == "published") return false
        check(state.ready == job) { "Compaction job is not ready or its boundaries do not match." }
        connection.prepareStatement("SELECT state FROM jpgmq.storage_windows WHERE topic_id=? AND window_id=? FOR UPDATE").use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, job.window)
            statement.executeQuery().use { rows -> check(rows.next() && rows.getString(1) == "sealed") { "Compaction source is not sealed." } }
        }
        connection.prepareStatement("SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=? AND partition_id=? FOR UPDATE").use { statement ->
            statement.setLong(1, topic.id)
            statement.setInt(2, job.partition)
            statement.executeQuery().use { rows -> check(rows.next() && rows.getLong(1) == job.startOffset) { "Compaction frontier changed." } }
        }
        val source = """
            FROM jpgmq.compaction_candidates c
            JOIN jpgmq.topic_${topic.id}_w${job.window} r
              ON r.partition_id=c.partition_id AND r.record_offset=c.record_offset AND r.window_id=c.window_id
            WHERE c.topic_id=? AND c.job_id=?
        """.trimIndent()
        connection.prepareStatement("""
            DELETE FROM jpgmq.compacted_${topic.id} b USING (SELECT r.* $source) d
            WHERE b.partition_id=d.partition_id AND b.key_hash=sha256(d.key) AND b.key=d.key
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, job.id)
            statement.executeUpdate()
        }
        connection.prepareStatement("""
            INSERT INTO jpgmq.compacted_${topic.id} (partition_id,record_offset,key,value,headers,appended_at)
            SELECT r.partition_id,r.record_offset,r.key,r.value,r.headers,r.appended_at $source
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setLong(2, job.id)
            check(statement.executeUpdate() == job.keys) { "Compaction candidate records are missing." }
        }
        connection.prepareStatement("UPDATE jpgmq.compaction_frontiers SET next_offset=? WHERE topic_id=? AND partition_id=?").use { statement ->
            statement.setLong(1, job.targetOffset)
            statement.setLong(2, topic.id)
            statement.setInt(3, job.partition)
            check(statement.executeUpdate() == 1)
        }
        connection.prepareStatement("UPDATE jpgmq.compaction_state SET status='published' WHERE topic_id=?").use { statement ->
            statement.setLong(1, topic.id)
            check(statement.executeUpdate() == 1)
        }
        return true
    }

    private fun claim(connection: Connection, topic: Topic): Pending? {
        val state = lockState(connection, topic)
        BootstrapValidity.expire(connection, topic.id)
        if (state.status == "building" || state.status == "ready") return state
        // Bootstrap initiation also holds this controller: pending jobs predate its sampled
        // heads, and newly claimed ranges cannot move required representatives past a cap.
        // Check age AFTER choosing the oldest uncovered input: server wall time need not be monotonic.
        val range = connection.prepareStatement("""
            SELECT window_id,partition_id,start_offset,end_offset FROM (
                SELECT w.window_id,e.partition_id,f.next_offset AS start_offset,least(e.next_offset,cap.target) AS end_offset,
                       w.sealed_at,t.compaction_lag_millis
                FROM jpgmq.storage_windows w
                JOIN jpgmq.window_partition_ends e USING(topic_id,window_id)
                JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)
                JOIN jpgmq.topics t ON t.id=w.topic_id
                CROSS JOIN LATERAL (
                    SELECT coalesce(min(a.bootstrap_target),9223372036854775807) AS target
                    FROM jpgmq.group_assignments a WHERE a.topic_id=f.topic_id AND a.partition_id=f.partition_id
                      AND a.bootstrap_target IS NOT NULL AND NOT a.bootstrap_complete AND a.bootstrap_valid_until IS NOT NULL
                ) cap
                WHERE w.topic_id=? AND w.state='sealed' AND f.next_offset<least(e.next_offset,cap.target)
                ORDER BY w.window_id,e.partition_id LIMIT 1
            ) oldest
            WHERE extract(epoch FROM (clock_timestamp()-sealed_at))*1000>=compaction_lag_millis
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.executeQuery().use { rows ->
                if (!rows.next()) return null
                Pending(Math.incrementExact(state.id), "building", rows.getLong(1), rows.getInt(2), rows.getLong(3), rows.getLong(4))
            }
        }
        connection.prepareStatement("DELETE FROM jpgmq.compaction_candidates WHERE topic_id=?").use { statement ->
            statement.setLong(1, topic.id)
            statement.executeUpdate()
        }
        connection.prepareStatement("""
            UPDATE jpgmq.compaction_state SET job_id=?,status='building',window_id=?,partition_id=?,start_offset=?,end_offset=?,
                target_offset=NULL,source_records=NULL,source_bytes=NULL,winner_count=NULL WHERE topic_id=?
        """.trimIndent()).use { statement ->
            statement.setLong(1, range.id)
            statement.setLong(2, range.window)
            statement.setInt(3, range.partition)
            statement.setLong(4, range.start)
            statement.setLong(5, range.end)
            statement.setLong(6, topic.id)
            check(statement.executeUpdate() == 1)
        }
        return range
    }

    @JvmSynthetic
    fun lockController(connection: Connection, topic: Topic) { lockState(connection, topic) }

    private fun lockState(connection: Connection, topic: Topic): Pending {
        require(!connection.autoCommit) { "Compaction publication requires a caller-managed transaction." }
        return connection.prepareStatement("""
            SELECT s.*,current_setting('transaction_isolation') AS isolation FROM jpgmq.compaction_state s JOIN jpgmq.topics t ON t.id=s.topic_id
            WHERE s.topic_id=? AND t.name=? AND t.partition_count=? AND t.compacted
              AND t.retention_millis IS NOT DISTINCT FROM ?
              AND t.compaction_lag_millis=? AND t.tombstone_retention_millis IS NOT DISTINCT FROM ? FOR UPDATE OF s
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setString(2, topic.config.name)
            statement.setInt(3, topic.config.partitionCount)
            val retention = topic.config.retention
            if (retention == null) statement.setNull(4, java.sql.Types.BIGINT) else statement.setLong(4, retention.toMillis())
            statement.setLong(5, topic.config.compactionLag.toMillis())
            statement.setObject(6, topic.config.tombstoneRetention?.toMillis(), java.sql.Types.BIGINT)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Compacted topic ${topic.id} is absent or its definition does not match." }
                require(rows.getString("isolation") == "read committed") { "Compaction publication requires READ COMMITTED isolation." }
                val status = rows.getString("status")
                val id = rows.getLong("job_id")
                val window = rows.getLong("window_id")
                val partition = rows.getInt("partition_id")
                val start = rows.getLong("start_offset")
                val end = rows.getLong("end_offset")
                val ready = if (status == "ready" || status == "published") CompactionJob(topic.id, id, window, partition, start, end,
                    rows.getLong("target_offset"), rows.getInt("source_records"), rows.getLong("source_bytes"), rows.getInt("winner_count")) else null
                Pending(id, status, window, partition, start, end, ready)
            }
        }
    }

    private inline fun <T> transaction(dataSource: DataSource, action: (Connection) -> T): T = dataSource.connection.useBorrowed { connection ->
        require(connection.autoCommit) { "Compaction requires clean auto-commit connections." }
        connection.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } }
        catch (error: Throwable) {
            try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            throw error
        }
    }

    private data class Pending(val id: Long, val status: String, val window: Long, val partition: Int, val start: Long, val end: Long, val ready: CompactionJob? = null)
    private data class Delta(val target: Long, val records: Int, val bytes: Long, val offsets: List<Long>)
}

private fun prepareSql(topic: Long, window: Long): String = """
    WITH prefix AS MATERIALIZED (
        SELECT record_offset, coalesce(octet_length(key),0)::bigint+coalesce(octet_length(value),0)+octet_length(headers) AS bytes
        FROM jpgmq.topic_${topic}_w$window WHERE partition_id=? AND record_offset>=? AND record_offset<?
        ORDER BY record_offset LIMIT 10000
    ), sized AS (
        SELECT *,sum(bytes) OVER (ORDER BY record_offset) AS total,row_number() OVER (ORDER BY record_offset) AS ordinal FROM prefix
    ), included AS MATERIALIZED (
        SELECT * FROM sized WHERE total<=8388608 OR ordinal=1
    ), winners AS (
        SELECT DISTINCT ON(r.key) r.record_offset
        FROM included i JOIN jpgmq.topic_${topic}_w$window r USING(record_offset)
        WHERE r.partition_id=? ORDER BY r.key,r.record_offset DESC
    )
    SELECT CASE WHEN (SELECT count(*) FROM included)=(SELECT count(*) FROM prefix) AND (SELECT count(*) FROM prefix)<10000
                THEN ? ELSE (SELECT max(record_offset)+1 FROM included) END,
           (SELECT count(*) FROM included),coalesce((SELECT sum(bytes) FROM included),0),
           ARRAY(SELECT record_offset FROM winners ORDER BY record_offset)
""".trimIndent()
