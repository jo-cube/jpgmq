package io.github.jocube.jpgmq

import org.postgresql.PGStatement
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Types

internal data class Move(val partition: TopicPartition, val generation: Long, val saved: Long, val target: Long)

internal data class Saved(val position: Long, val generation: Long)

internal class Change(
    val member: Member,
    val moves: List<Move>,
    val seek: Boolean = false,
    val boundary: Boundary? = null,
) {
    val announced = mutableSetOf<TopicPartition>()
    val targets = if (boundary == null) null else mutableMapOf<TopicPartition, Long>()

    fun partitions(): String = moves.joinToString(limit = 16) { it.partition.toString() }

    private fun statement(c: Connection, sql: String): PreparedStatement {
        val s = c.prepareStatement(sql)
        try {
            s.setObject(1, moves.map { it.partition.topic.id }.toLongArray(), Types.ARRAY)
            s.setObject(2, moves.map { it.partition.partition }.toIntArray(), Types.ARRAY)
            s.setObject(3, moves.map { it.generation }.toLongArray(), Types.ARRAY)
            s.setObject(4, moves.map { it.saved }.toLongArray(), Types.ARRAY)
            s.setObject(5, moves.map { it.target }.toLongArray(), Types.ARRAY)
            s.setLong(6, member.group)
            s.setObject(7, member.id)
            return s
        } catch (error: Throwable) {
            runCatching { s.close() }.onFailure { error.addSuppressed(it) }
            throw error
        }
    }

    private val wanted = """
        SELECT * FROM ROWS FROM (pg_catalog.unnest(?::bigint[]), pg_catalog.unnest(?::int[]),
            pg_catalog.unnest(?::bigint[]), pg_catalog.unnest(?::bigint[]), pg_catalog.unnest(?::bigint[])) w(t,p,g,k,target)
    """

    private val input get() = """
        WITH wanted AS MATERIALIZED (
            $wanted
        ), held AS MATERIALIZED (
            SELECT a.group_id,a.topic_id,a.partition_id,a.generation,a.position,w.g,w.k,w.target
            FROM jpgmq.assignments a JOIN wanted w ON a.topic_id=w.t AND a.partition_id=w.p
            WHERE (a.group_id,a.member_id)=($currentMember)
            ORDER BY a.topic_id,a.partition_id FOR NO KEY UPDATE OF a
        )
    """

    private val key = "(a.group_id,a.topic_id,a.partition_id)=(h.group_id,h.topic_id,h.partition_id)"

    // Observe without pinning assignments during arbitrary application work.
    fun begin(c: Connection): String? = statement(c, """
        WITH wanted AS (
            $wanted
        )
        SELECT pg_catalog.pg_current_xact_id()::pg_catalog.text
        FROM wanted w JOIN jpgmq.assignments a ON a.topic_id=w.t AND a.partition_id=w.p
        WHERE (a.group_id,a.member_id)=($currentMember) AND a.generation=w.g
            AND a.position=w.k ${if (seek) "" else "AND w.target>w.k"} AND pg_catalog.current_setting('transaction_isolation')='read committed'
        HAVING pg_catalog.count(*)=(SELECT pg_catalog.count(*) FROM wanted)
    """).use { s ->
        // Never change planner settings before application SQL. Replan just this check instead.
        if (s.isWrapperFor(PGStatement::class.java)) s.unwrap(PGStatement::class.java).prepareThreshold = 0
        s.executeQuery().use { r ->
            if (!r.next()) return null
            r.getString(1)
        }
    }

    private val update get() = when {
        boundary == Boundary.BEGINNING -> """
            (position,start_floor,start_target,eligible,restarts) = (
                SELECT ${boundary.offset(moves.map { it.partition })},f.compacted_to,
                       CASE WHEN f.topic_id IS NOT NULL THEN n.next_offset END,
                       CASE WHEN f.topic_id IS NOT NULL THEN true END,coalesce(a.restarts,0)+1
                FROM jpgmq.heads n LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)
                WHERE n.topic_id=h.topic_id AND n.partition_id=h.partition_id
            )
        """
        boundary == Boundary.END -> """
            position=(SELECT next_offset FROM jpgmq.heads WHERE topic_id=h.topic_id AND partition_id=h.partition_id),
            eligible=CASE WHEN a.eligible IS NOT NULL THEN false END
        """
        seek && moves.first().partition.topic.compacted -> "position=h.target,eligible=false"
        else -> "position=h.target"
    }

    fun apply(c: Connection, transaction: String? = null): Boolean = statement(c, INDEXED_PLAN + """
        $input, valid AS MATERIALIZED (
            SELECT pg_catalog.count(*)=(SELECT pg_catalog.count(*) FROM wanted) AS ok
            FROM held WHERE generation=g AND position=k
                ${if (transaction == null) "" else "AND pg_catalog.pg_current_xact_id_if_assigned()=?::pg_catalog.xid8"}
        ), moved AS (
            UPDATE jpgmq.assignments a SET $update${if (seek) ",generation=h.g+1" else ""}
            FROM held h,valid v WHERE $key AND a.group_id=? AND v.ok RETURNING ${if (boundary != null) "a.position,a.topic_id,a.partition_id" else "1"}
        )
        SELECT ${if (boundary != null) "position,topic_id,partition_id" else "pg_catalog.count(*),NULL::bigint,NULL::int"} FROM moved
        UNION ALL
        SELECT NULL,topic_id,partition_id FROM jpgmq.assignments
        WHERE group_id=? AND member_id=? AND next_member_id IS NOT NULL
    """).use { s ->
        var param = 8
        if (transaction != null) s.setString(param++, transaction)
        // The join to held alone can scan the whole index when assignments looked empty.
        s.setLong(param++, member.group)
        s.setLong(param++, member.group)
        s.setObject(param, member.id)
        s.indexedQuery(autoCommitWrite = transaction == null).use { r ->
            var accepted = false
            while (r.next()) {
                val value = r.getLong(1)
                if (r.wasNull()) {
                    announced.add(TopicPartition(member.topics.getValue(r.getLong(2)), r.getInt(3)))
                } else {
                    if (targets == null) accepted = value == moves.size.toLong()
                    else targets[TopicPartition(member.topics.getValue(r.getLong(2)), r.getInt(3))] = value
                }
            }
            targets?.let { it.size == moves.size } ?: accepted
        }
    }

    // A seek already advanced g if it was stored. Fence both outcomes
    // beyond g+1, preserving the distinction even on a repeated recovery.
    private val fence get() = if (seek)
        "CASE WHEN h.generation<=h.g+1 THEN h.generation+2 ELSE h.generation END" else "h.g+1"

    fun recover(c: Connection): Map<TopicPartition, Saved> = statement(c, """
        $input
        UPDATE jpgmq.assignments a SET generation=$fence
        FROM held h WHERE $key AND h.generation BETWEEN h.g AND h.g+${if (seek) 3 else 1}
        RETURNING a.topic_id,a.partition_id,a.position,a.generation
    """).use { s ->
        s.executeQuery().use { r ->
            buildMap {
                while (r.next()) {
                    val p = TopicPartition(member.topics.getValue(r.getLong(1)), r.getInt(2))
                    put(p, Saved(r.getLong(3), r.getLong(4)))
                }
            }
        }
    }
}

internal enum class Boundary {
    BEGINNING, END;

    fun offset(partitions: Collection<TopicPartition>): String {
        if (this == END) return "n.next_offset"
        val logs = partitions.map { it.topic }.distinct().filterNot { it.compacted }
        if (logs.isEmpty()) return "f.expired_to"
        return logs.joinToString(" ", "CASE n.topic_id ", " ELSE f.expired_to END") {
            """WHEN ${it.id} THEN coalesce((SELECT base_offset FROM jpgmq.log_${it.id}
               WHERE partition_id=n.partition_id ORDER BY last_offset LIMIT 1),n.next_offset)"""
        }
    }

    private val lookup get() = if (this == END) "JOIN jpgmq.heads n ON n.topic_id=w.t AND n.partition_id=w.p" else """
        JOIN LATERAL (
            SELECT topic_id,partition_id,next_offset FROM jpgmq.heads
            WHERE topic_id=w.t AND partition_id=w.p LIMIT 1
        ) n ON true
        LEFT JOIN LATERAL (
            SELECT expired_to FROM jpgmq.floors WHERE topic_id=w.t AND partition_id=w.p LIMIT 1
        ) f ON true
    """

    fun read(c: Connection, partitions: Set<TopicPartition>): Map<TopicPartition, Long> = c.prepareStatement("""
        ${if (this == BEGINNING) INDEXED_PLAN else ""}
        SELECT n.topic_id,n.partition_id,${offset(partitions)}
        FROM ROWS FROM (pg_catalog.unnest(?::bigint[]), pg_catalog.unnest(?::int[])) w(t,p)
        $lookup
        WHERE NOT pg_catalog.pg_is_in_recovery()
    """.trimStart()).use { s ->
        s.setObject(1, partitions.map { it.topic.id }.toLongArray(), Types.ARRAY)
        s.setObject(2, partitions.map { it.partition }.toIntArray(), Types.ARRAY)
        val topics = partitions.associate { it.topic.id to it.topic }
        val result = if (this == BEGINNING) s.indexedQuery() else s.executeQuery()
        result.use { rows ->
            buildMap {
                while (rows.next()) {
                    val p = TopicPartition(topics.getValue(rows.getLong(1)), rows.getInt(2))
                    put(p, rows.getLong(3))
                    check(!rows.wasNull()) { "Missing floor for $p." }
                }
                if (size != partitions.size) throw SQLException("Missing head or standby server.")
            }
        }
    }
}
