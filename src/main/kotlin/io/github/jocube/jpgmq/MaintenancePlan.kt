package io.github.jocube.jpgmq

import java.sql.Connection
import java.time.Duration

internal data class MaintenancePlan(
    val topic: Topic,
    val window: Long?,
    val compact: Boolean,
    val reclaim: Boolean,
    val expirePartition: Int?,
    val prune: Boolean,
    val nextPartition: Int,
) {
    val needed: Boolean get() = window != null || compact || reclaim || expirePartition != null || prune
}

// Discovery is a bounded hint. Existing storage entry points recheck every invariant.
internal fun maintenancePlan(connection: Connection, topic: Topic, partition: Int): MaintenancePlan {
    val tombstone = if (topic.config.compacted) """(
        SELECT extract(epoch FROM (clock_timestamp()-b.appended_at))*1000>=t.tombstone_retention_millis
        FROM jpgmq.compacted_${topic.id} b WHERE b.partition_id=? AND b.value IS NULL
        ORDER BY b.appended_at,b.record_offset LIMIT 1
    )""" else "false"
    return connection.prepareStatement("""
        SELECT t.active_window,
            EXISTS(SELECT 1 FROM jpgmq.storage_windows WHERE topic_id=t.id AND state='prepared') OR
            CASE WHEN EXISTS(
                SELECT 1 FROM jpgmq.partition_offsets p LEFT JOIN jpgmq.window_partition_ends e
                    ON e.topic_id=p.topic_id AND e.partition_id=p.partition_id AND e.window_id=t.active_window-1
                WHERE p.topic_id=t.id AND p.next_offset>coalesce(e.next_offset,0)
            ) THEN extract(epoch FROM(clock_timestamp()-a.activated_at))*1000>=? OR
                pg_total_relation_size(('jpgmq.topic_'||t.id||'_w'||t.active_window)::regclass)>=? ELSE false END AS rotate,
            t.compacted AND (
                EXISTS(SELECT 1 FROM jpgmq.compaction_state WHERE topic_id=t.id AND status IN ('building','ready')) OR
                EXISTS(SELECT 1 FROM jpgmq.group_assignments WHERE topic_id=t.id AND bootstrap_target IS NOT NULL
                    AND NOT bootstrap_complete AND bootstrap_valid_until<=clock_timestamp()) OR
                EXISTS(SELECT 1 FROM jpgmq.storage_windows w JOIN jpgmq.window_partition_ends e USING(topic_id,window_id)
                    JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)
                    WHERE w.topic_id=t.id AND w.state='sealed' AND f.next_offset<e.next_offset
                        AND extract(epoch FROM(clock_timestamp()-w.sealed_at))*1000>=t.compaction_lag_millis
                        AND NOT EXISTS(SELECT 1 FROM jpgmq.group_assignments g WHERE g.topic_id=t.id AND g.partition_id=e.partition_id
                            AND g.bootstrap_target IS NOT NULL AND NOT g.bootstrap_complete AND g.bootstrap_valid_until IS NOT NULL
                            AND g.bootstrap_target<=f.next_offset))
            ) AS compact,
            w.state='reclaiming' OR (w.state='sealed' AND (
                (NOT t.compacted AND extract(epoch FROM(clock_timestamp()-w.sealed_at))*1000>=t.retention_millis) OR (t.compacted AND (
                    NOT EXISTS(SELECT 1 FROM jpgmq.window_partition_ends e JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)
                        WHERE e.topic_id=t.id AND e.window_id=w.window_id AND e.next_offset>f.next_offset)
                    AND NOT EXISTS(SELECT 1 FROM jpgmq.compaction_state WHERE topic_id=t.id AND window_id=w.window_id AND status IN ('building','ready'))
                )))) AS reclaim,
            coalesce($tombstone,false) AND NOT EXISTS(
                SELECT 1 FROM jpgmq.group_assignments g WHERE g.topic_id=t.id AND g.partition_id=?
                    AND g.bootstrap_target IS NOT NULL AND NOT g.bootstrap_complete AND g.bootstrap_valid_until IS NOT NULL
            ) AS expire,
            EXISTS(SELECT 1 FROM jpgmq.storage_windows obsolete WHERE ${WindowMetadata.eligibleSql}) AS prune
        FROM jpgmq.topics t JOIN jpgmq.storage_windows a ON a.topic_id=t.id AND a.window_id=t.active_window
        LEFT JOIN LATERAL(SELECT * FROM jpgmq.storage_windows WHERE topic_id=t.id AND state IN ('sealed','reclaiming') ORDER BY window_id LIMIT 1)w ON true
        WHERE t.id=?
    """.trimIndent()).use { statement ->
        var index = 1
        statement.setLong(index++, rotationInterval(topic.config).toMillis())
        statement.setLong(index++, rotationBytes(topic.config))
        if (topic.config.compacted) statement.setInt(index++, partition)
        statement.setInt(index++, partition)
        statement.setLong(index, topic.id)
        statement.executeQuery().use { rows ->
            check(rows.next())
            MaintenancePlan(
                topic, if (rows.getBoolean(2)) Math.incrementExact(rows.getLong(1)) else null,
                rows.getBoolean(3), rows.getBoolean(4), if (rows.getBoolean(5)) partition else null,
                rows.getBoolean(6), (partition + 1) % topic.config.partitionCount,
            )
        }
    }
}

// Aim for about 64 retained time windows, within one hour to one day. The large plain
// size backstop can exceed that count: no fixed child-count bound also bounds bytes.
internal fun rotationInterval(config: TopicConfig): Duration = when {
    config.compacted -> Duration.ofMinutes(15)
    config.retention == null -> Duration.ofDays(1)
    else -> Duration.ofMillis((config.retention.toMillis() / 64).coerceIn(3_600_000, 86_400_000))
}

internal fun rotationBytes(config: TopicConfig): Long = if (config.compacted) 1024L * 1024 * 1024 else 256L * 1024 * 1024 * 1024
