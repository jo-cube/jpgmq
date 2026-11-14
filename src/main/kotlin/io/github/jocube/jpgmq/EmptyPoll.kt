package io.github.jocube.jpgmq

import java.sql.Connection

internal object EmptyPoll {
    // A negative result is only a hint to take the authoritative locked path. A positive
    // result delivers nothing and changes no cursor. All evidence belongs to one snapshot.
    fun verified(connection: Connection, member: GroupMember, generations: Map<Int, Long>, positions: Map<Int, Long>): Boolean {
        val ordered = generations.keys.sorted()
        val partitions = connection.createArrayOf("integer", ordered.toTypedArray())
        val fences = connection.createArrayOf("bigint", ordered.map(generations::getValue).toTypedArray())
        val cursors = connection.createArrayOf("bigint", ordered.map(positions::getValue).toTypedArray())
        try {
            return connection.prepareStatement("""
                WITH requested AS MATERIALIZED (
                    SELECT * FROM unnest(?::integer[],?::bigint[],?::bigint[]) AS r(partition_id,generation,cursor)
                ), member AS MATERIALIZED (
                    SELECT group_id,member_id FROM jpgmq.group_members
                    WHERE group_id=? AND member_id=? AND lease_until>clock_timestamp()
                ), owned AS MATERIALIZED (
                    SELECT a.* FROM jpgmq.group_assignments a JOIN member m USING(group_id,member_id)
                )
                SELECT EXISTS(SELECT 1 FROM member)
                    AND (SELECT count(*) FROM owned)=(SELECT count(*) FROM requested)
                    AND (SELECT count(*)= (SELECT count(*) FROM requested) AND coalesce(bool_and(
                        a.generation=r.generation AND a.next_offset IS NOT NULL AND a.next_offset=r.cursor
                        AND (a.bootstrap_target IS NULL OR a.bootstrap_complete)
                        AND r.cursor>=f.next_offset AND r.cursor>=f.deletion_offset
                        AND r.cursor=p.next_offset),true)
                    FROM requested r JOIN owned a USING(partition_id)
                    JOIN jpgmq.replay_floors f USING(topic_id,partition_id)
                    JOIN jpgmq.partition_offsets p USING(topic_id,partition_id))
            """.trimIndent()).use { statement ->
                statement.queryTimeout = 5
                statement.setArray(1, partitions)
                statement.setArray(2, fences)
                statement.setArray(3, cursors)
                statement.setLong(4, member.groupId)
                statement.setObject(5, member.id)
                statement.executeQuery().use { rows -> check(rows.next()); rows.getBoolean(1) }
            }
        } finally {
            try { partitions.free() } finally { try { fences.free() } finally { cursors.free() } }
        }
    }
}
