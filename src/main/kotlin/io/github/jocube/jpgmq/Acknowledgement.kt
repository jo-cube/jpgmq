package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Types
import java.util.UUID

/** Position write failed. Discard outstanding batches and poll again. Reconcile effects first if [outcome] is unknown. */
public class CommitException internal constructor(
    /** What the consumer could establish about the transaction. */
    public val outcome: WriteOutcome,
    cause: Throwable,
) : SQLException("${cause.diagnostic()} [$outcome]" + when (outcome) {
    WriteOutcome.NOT_COMMITTED -> if (cause is SQLException) " Discard outstanding batches and poll again." else ""
    WriteOutcome.UNKNOWN -> " Check durable effects before replay. Poll to resolve the pending write."
}, (cause as? SQLException)?.sqlState, cause)

internal data class Move(val partition: TopicPartition, val generation: Long, val saved: Long, val target: Long, val restarts: Long = 0)

internal data class Saved(val position: Long, val restarts: Long, val eligible: Boolean, val receipt: UUID?)

internal class Change(
    val member: Member,
    val moves: List<Move>,
    val seek: Boolean = false,
    val boundary: Boundary? = null,
) {
    val announced = mutableSetOf<TopicPartition>()
    val targets = if (boundary == null) null else mutableMapOf<TopicPartition, Long>()
    // A compacted restart has a known previous counter. Time topics do
    // not send one, and seeking to the end must not count as a restart.
    private val receipt = if (boundary == Boundary.END ||
        boundary == Boundary.BEGINNING && moves.any { !it.partition.topic.compacted }) UUID.randomUUID() else null

    fun stored(move: Move, seen: Saved): Boolean = when {
        boundary == Boundary.BEGINNING && move.partition.topic.compacted -> seen.restarts == move.restarts + 1
        boundary != null -> seen.receipt == receipt
        seek && move.partition.topic.compacted -> !seen.eligible && seen.position == move.target
        else -> seen.position == move.target
    }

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
            WHERE (a.group_id,a.member_id)=($currentMember)
            ORDER BY a.topic_id,a.partition_id FOR NO KEY UPDATE OF a
        )
    """

    private val key = "(a.group_id,a.topic_id,a.partition_id)=(h.group_id,h.topic_id,h.partition_id)"

    // Observe without pinning assignments during arbitrary application work.
    fun begin(c: Connection): String? = statement(c, """
        WITH wanted AS (
            SELECT * FROM unnest(?::bigint[],?::int[],?::bigint[],?::bigint[],?::bigint[]) w(t,p,g,k,target)
        )
        SELECT pg_current_xact_id()::text
        FROM wanted w JOIN jpgmq.assignments a ON a.topic_id=w.t AND a.partition_id=w.p
        WHERE (a.group_id,a.member_id)=($currentMember) AND a.generation=w.g
            AND a.position=w.k ${if (seek) "" else "AND w.target>w.k"} AND current_setting('transaction_isolation')='read committed'
        HAVING count(*)=(SELECT count(*) FROM wanted)
    """).use { s ->
        s.executeQuery().use { r ->
            if (!r.next()) return null
            r.getString(1)
        }
    }

    private val update get() = when {
        boundary == Boundary.BEGINNING -> """
            (position,started_at,start_target,eligible,restarts) = (
                SELECT ${boundary.offset(moves.map { it.partition })},f.compacted_to,
                       CASE WHEN f.topic_id IS NOT NULL THEN n.next_offset END,
                       CASE WHEN f.topic_id IS NOT NULL THEN true END,coalesce(h.restarts,0)+1
                FROM jpgmq.heads n LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)
                WHERE n.topic_id=h.topic_id AND n.partition_id=h.partition_id
            )${if (receipt != null) ",boundary_seek=?" else ""}
        """
        boundary == Boundary.END -> """
            position=(SELECT next_offset FROM jpgmq.heads WHERE topic_id=h.topic_id AND partition_id=h.partition_id),
            eligible=CASE WHEN h.eligible IS NOT NULL THEN false END,boundary_seek=?
        """
        seek && moves.first().partition.topic.compacted -> "position=h.target,eligible=false"
        else -> "position=h.target"
    }

    fun apply(c: Connection, transaction: String? = null): Boolean = statement(c, """
        $input, valid AS MATERIALIZED (
            SELECT count(*)=(SELECT count(*) FROM wanted) AS ok
            FROM held WHERE generation=g AND position=k
                ${if (transaction == null) "" else "AND pg_current_xact_id_if_assigned()=?::xid8"}
        ), moved AS (
            UPDATE jpgmq.assignments a SET $update
            FROM held h,valid v WHERE $key AND v.ok RETURNING ${if (boundary != null) "a.position,a.topic_id,a.partition_id" else "1"}
        )
        SELECT ${if (boundary != null) "position,topic_id,partition_id" else "count(*),NULL::bigint,NULL::int"} FROM moved
        UNION ALL
        SELECT NULL,topic_id,partition_id FROM jpgmq.assignments
        WHERE group_id=? AND member_id=? AND next_member_id IS NOT NULL
    """).use { s ->
        var param = 8
        if (transaction != null) s.setString(param++, transaction)
        if (receipt != null) s.setObject(param++, receipt)
        s.setLong(param++, member.group)
        s.setObject(param, member.id)
        // Only a rejection during execution proves the auto-commit write failed.
        // A later failure decoding the reply or recycling the loan still needs a fence.
        val result = try { s.executeQuery() } catch (error: SQLException) {
            if (transaction == null && error.sqlState == "57014") throw CommitException(WriteOutcome.NOT_COMMITTED, error)
            throw error
        }
        result.use { r ->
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

    // The locked versions, including changes committed after our snapshot, decide.
    // Write a fixed successor. A delayed repeat must never increment it again.
    fun recover(c: Connection): Map<TopicPartition, Saved> = statement(c, """
        $input
        UPDATE jpgmq.assignments a SET generation=h.g+1
        FROM held h WHERE $key AND h.generation IN (h.g,h.g+1)
        RETURNING a.partition_id,a.position,a.restarts,a.eligible,a.topic_id,a.boundary_seek
    """).use { s ->
        s.executeQuery().use { r ->
            val topics = moves.associateBy { it.partition.topic.id }
            buildMap {
                while (r.next()) {
                    val topic = topics.getValue(r.getLong(5)).partition.topic
                    put(TopicPartition(topic, r.getInt(1)), Saved(r.getLong(2), r.getLong(3), r.getBoolean(4), r.getObject(6, UUID::class.java)))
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

    fun read(c: Connection, partitions: Set<TopicPartition>): Map<TopicPartition, Long> = c.prepareStatement("""
        SELECT n.topic_id,n.partition_id,${offset(partitions)}
        FROM unnest(?::bigint[],?::int[]) w(t,p)
        JOIN jpgmq.heads n ON n.topic_id=w.t AND n.partition_id=w.p
        ${if (this == BEGINNING) "LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)" else ""}
        WHERE NOT pg_is_in_recovery()
    """).use { s ->
        s.setObject(1, partitions.map { it.topic.id }.toLongArray(), Types.ARRAY)
        s.setObject(2, partitions.map { it.partition }.toIntArray(), Types.ARRAY)
        val topics = partitions.associate { it.topic.id to it.topic }
        s.executeQuery().use { rows ->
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
