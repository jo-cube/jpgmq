package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Types

public enum class CommitOutcome { NOT_COMMITTED, UNKNOWN }

public class CommitException internal constructor(
    public val outcome: CommitOutcome,
    cause: Throwable,
) : SQLException("$outcome. ${cause.message}", (cause as? SQLException)?.sqlState, cause)

internal data class Move(val partition: TopicPartition, val generation: Long, val saved: Long, val target: Long)

internal data class Saved(val position: Long, val restarts: Long, val eligible: Boolean)

internal class Change(
    val member: Member,
    val moves: List<Move>,
    val seek: Boolean = false,
    var restartFrom: Long? = null,
) {
    val announced = mutableSetOf<TopicPartition>()
    val restarting get() = restartFrom != null
    private val resample get() = restarting && moves.first().partition.topic.compacted
    var restartedAt: Long? = null
        private set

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

    private val input get() = """
        WITH wanted AS MATERIALIZED (
            SELECT * FROM unnest(?::bigint[],?::int[],?::bigint[],?::bigint[],?::bigint[]) w(t,p,g,k,target)
        ), held AS MATERIALIZED (
            SELECT a.*,w.g,w.k,w.target FROM jpgmq.assignments a JOIN wanted w ON a.topic_id=w.t AND a.partition_id=w.p
            WHERE a.group_id=?
            ORDER BY a.topic_id,a.partition_id FOR NO KEY UPDATE OF a
        )
    """

    private val key = "(a.group_id,a.topic_id,a.partition_id)=(h.group_id,h.topic_id,h.partition_id)"

    // Observe without pinning assignments during arbitrary application work.
    fun begin(c: Connection): String? = statement(c, """
        WITH wanted AS (
            SELECT * FROM unnest(?::bigint[],?::int[],?::bigint[],?::bigint[],?::bigint[]) w(t,p,g,k,target)
        )
        SELECT pg_current_xact_id()::text${if (restarting) ",coalesce(max(a.restarts),0)" else ""}
        FROM wanted w JOIN jpgmq.assignments a ON a.topic_id=w.t AND a.partition_id=w.p
        WHERE a.group_id=? AND a.member_id=? AND a.generation=w.g
            AND a.position=w.k ${if (restarting) "" else "AND w.target>w.k"} AND current_setting('transaction_isolation')='read committed'
        HAVING count(*)=(SELECT count(*) FROM wanted)
    """).use { s ->
        s.executeQuery().use { r ->
            if (!r.next()) return null
            if (restarting) restartFrom = r.getLong(2)
            r.getString(1)
        }
    }

    private val update get() = when {
        resample -> """
            (position,started_at,start_target,eligible,restarts) = (
                SELECT f.expired_to,f.compacted_to,n.next_offset,true,h.restarts+1
                FROM jpgmq.floors f JOIN jpgmq.heads n USING (topic_id,partition_id)
                WHERE f.topic_id=h.topic_id AND f.partition_id=h.partition_id
            )
        """
        restarting -> "position=h.target,restarts=coalesce(h.restarts,0)+1"
        seek && moves.first().partition.topic.compacted -> "position=h.target,eligible=false"
        else -> "position=h.target"
    }

    fun apply(c: Connection, transaction: String? = null): Boolean = statement(c, """
        $input, valid AS MATERIALIZED (
            SELECT count(*)=(SELECT count(*) FROM wanted) AS ok
            FROM held WHERE member_id=? AND generation=g AND position=k
                ${if (transaction == null) "" else "AND pg_current_xact_id_if_assigned()=?::xid8"}
        ), moved AS (
            UPDATE jpgmq.assignments a SET $update
            FROM held h,valid v WHERE $key AND v.ok RETURNING ${if (restarting) "a.position" else "1"}
        )
        SELECT count(*),${if (restarting) "max(position)" else "NULL::bigint"},NULL::int FROM moved
        UNION ALL
        SELECT NULL,topic_id,partition_id FROM jpgmq.assignments
        WHERE group_id=? AND member_id=? AND next_member_id IS NOT NULL
    """).use { s ->
        var param = 8
        if (transaction != null) s.setString(param++, transaction)
        s.setLong(param++, member.group)
        s.setObject(param, member.id)
        // Only a rejection during execution proves the auto-commit write failed.
        // A later failure decoding the reply or recycling the loan still needs a fence.
        val result = try { s.executeQuery() } catch (error: SQLException) {
            if (transaction == null && error.sqlState == "57014") throw CommitException(CommitOutcome.NOT_COMMITTED, error)
            throw error
        }
        result.use { r ->
            var accepted = false
            while (r.next()) {
                val count = r.getInt(1)
                if (r.wasNull()) {
                    announced.add(TopicPartition(member.topics.getValue(r.getLong(2)), r.getInt(3)))
                } else {
                    if (restarting) restartedAt = r.getLong(2)
                    accepted = count == moves.size
                }
            }
            accepted
        }
    }

    // The locked versions, including changes committed after our snapshot, decide.
    // Write a fixed successor. A delayed repeat must never increment it again.
    fun recover(c: Connection): Map<TopicPartition, Saved> = statement(c, """
        $input
        UPDATE jpgmq.assignments a SET generation=h.g+1
        FROM held h WHERE $key AND h.member_id=? AND h.generation IN (h.g,h.g+1)
        RETURNING a.partition_id,a.position,a.restarts,a.eligible,a.topic_id
    """).use { s ->
        s.executeQuery().use { r ->
            val topics = moves.associateBy { it.partition.topic.id }
            buildMap {
                while (r.next()) {
                    val topic = topics.getValue(r.getLong(5)).partition.topic
                    put(TopicPartition(topic, r.getInt(1)), Saved(r.getLong(2), r.getLong(3), r.getBoolean(4)))
                }
            }
        }
    }
}

internal fun boundary(c: Connection, p: TopicPartition, beginning: Boolean): Long {
    val topic = p.topic
    val offset = if (beginning) """
        coalesce((SELECT base_offset FROM jpgmq.log_${topic.id}
                  WHERE partition_id=h.partition_id ORDER BY last_offset LIMIT 1),next_offset)
    """ else "next_offset"
    return c.prepareStatement("""
        SELECT $offset FROM jpgmq.heads h WHERE topic_id=${topic.id} AND partition_id=? AND NOT pg_is_in_recovery()
    """).use {
        it.setInt(1, p.partition)
        it.executeQuery().use { r -> check(r.next()) { "Missing head for $p or standby server." }; r.getLong(1) }
    }
}
