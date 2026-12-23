package io.github.jocube.jpgmq

import org.postgresql.PGStatement
import java.sql.Connection
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Types
import java.time.Instant

/** Identity of a partition within a subscription. */
public data class TopicPartition(public val topic: Topic, public val partition: Int) {
    init { require(partition in 0 until topic.config.partitions) { "Invalid partition $partition for $topic." } }
    override fun toString(): String = "${topic.config.name} partition $partition"
}

public class ConsumerRecord internal constructor(
    public val topicPartition: TopicPartition,
    public val offset: Long,
    public val timestamp: Instant,
    public val key: ByteArray?,
    public val value: ByteArray?,
    public val headers: List<Header>,
)

public class ExpiredMessagesException internal constructor(
    public val groupId: String,
    public val topicPartition: TopicPartition,
    public val from: Long,
    public val until: Long,
) : SQLException("Group $groupId lost messages in $topicPartition within offsets [$from, $until). Seek explicitly.")

public class DataLossException internal constructor(
    public val groupId: String,
    public val topicPartition: TopicPartition,
    public val position: Long,
    public val head: Long,
) : SQLException("Database lost data for group $groupId, $topicPartition. Position $position exceeds head $head.")

internal data class Cursor(
    var generation: Long,
    var saved: Long,
    var delivered: Long = saved,
    // Empty intervals advance delivered without adding an acknowledgement obligation.
    var lastRecordEnd: Long = saved,
    var fetched: Long = saved,
    var floor: Long = 0,
    var target: Long? = null,
    var restarts: Long = 0,
    var skipTo: Long = 0,
)

internal class Page {
    val positions = linkedMapOf<TopicPartition, Cursor>()
    val records = ArrayDeque<ArrayDeque<ConsumerRecord>>()
    var rows = 0
    var charge = 0L
    var expired: ExpiredMessagesException? = null
    var rebalance = false
    var loss: DataLossException? = null
    var hole: String? = null
}

// Return metadata even for an idle or newly empty assignment. A null log row inside
// candidates proves exhaustion. A partition outside the budget has no candidate.
internal fun readSql(id: Long): String = """
    WITH me AS MATERIALIZED (
        SELECT group_id,member_id,rebalance OR EXISTS (
            SELECT FROM jpgmq.members x WHERE x.group_id=m.group_id AND x.topic_id=$id
            AND x.lease_until<=statement_timestamp()
        ) AS retry
        FROM jpgmq.members m WHERE group_id=? AND member_id=? AND topic_id=$id
        AND lease_until>statement_timestamp()
    ), input AS (
        SELECT ?::bigint[] AS generations, ?::bigint[] AS offsets
    ), owned AS MATERIALIZED (
        SELECT a.partition_id AS p,a.generation AS g,a.position AS k,
               i.pos AS f,h.next_offset AS n,a.partition_id < ? AS wrapped
        FROM me JOIN jpgmq.assignments a USING (group_id,member_id)
        JOIN jpgmq.heads h ON h.topic_id=a.topic_id AND h.partition_id=a.partition_id
        CROSS JOIN LATERAL (
            SELECT CASE WHEN generations[a.partition_id+1]=a.generation
                THEN offsets[a.partition_id+1] ELSE a.position END AS pos FROM input
        ) i
        WHERE a.topic_id=$id
    ), candidates AS (
        SELECT o.p,o.wrapped,l.*,greatest(l.bytes, (l.last_offset-l.base_offset+1)::int * 64) AS charge
        FROM (SELECT * FROM owned WHERE n>f ORDER BY wrapped,p) o
        LEFT JOIN LATERAL (
            SELECT base_offset,last_offset,bytes,slot FROM jpgmq.log_$id
            WHERE partition_id=o.p AND last_offset>=o.f ORDER BY last_offset LIMIT ?
        ) l ON true
        ORDER BY o.wrapped,o.p,l.last_offset LIMIT ?
    ), sized AS (
        SELECT *,sum(charge) OVER w - charge AS prior_bytes
        FROM candidates WINDOW w AS (ORDER BY wrapped,p,last_offset ROWS UNBOUNDED PRECEDING)
    ), page AS MATERIALIZED (
        -- Otherwise a nested loop can repeat the entire log scan for each assignment.
        SELECT * FROM sized WHERE last_offset IS NULL OR prior_bytes<?
    ), ordered AS (
        SELECT me.retry,o.p,o.g,o.k,o.f,o.n,o.wrapped,s.p AS candidate,s.base_offset,s.last_offset,s.slot,s.charge
        FROM me LEFT JOIN owned o ON true LEFT JOIN page s ON o.p=s.p
        ORDER BY o.wrapped,o.p,s.last_offset
    )
    SELECT o.retry,o.p,o.g,o.k,o.f,o.n,o.candidate,o.base_offset,o.last_offset,l.appended_at,l.keys,l.vals,l.headers,
           NOT pg_is_in_recovery() AND current_setting('transaction_isolation')='read committed',o.charge
    FROM ordered o LEFT JOIN LATERAL (
        -- Keep payloads out of the window, stored page and sorts.
        SELECT appended_at,keys,vals,headers FROM jpgmq.log_$id
        WHERE partition_id=o.p AND last_offset=o.last_offset AND slot=o.slot LIMIT 1
    ) l ON true
    ORDER BY o.wrapped,o.p,o.last_offset
""".trimIndent()

internal fun readPage(
    c: Connection,
    member: Member,
    groupId: String,
    positions: Map<TopicPartition, Cursor>,
    first: Int,
    limit: Int,
    budget: Int,
): Page? = c.prepareStatement(if (member.topic.compacted) compactReadSql(member.topic.id) else readSql(member.topic.id)).use { s ->
    // Large pages may drain a backlog before the usual five text results.
    // Prepare this query on first use if the pool permits named statements.
    if (s.isWrapperFor(PGStatement::class.java)) {
        val pg = s.unwrap(PGStatement::class.java)
        if (pg.prepareThreshold > 1) pg.prepareThreshold = 1
    }
    s.setLong(1, member.group)
    s.setObject(2, member.id)
    val size = if (positions.isEmpty()) 0 else member.topic.config.partitions
    val generations = LongArray(size) { -1 }
    val offsets = LongArray(size)
    for ((key, cursor) in positions) {
        val p = key.partition
        generations[p] = cursor.generation
        offsets[p] = cursor.fetched
    }
    s.setObject(3, generations, Types.ARRAY)
    s.setObject(4, offsets, Types.ARRAY)
    s.setInt(5, first)
    s.setInt(6, limit)
    s.setInt(7, limit)
    s.setInt(8, budget)
    s.executeQuery().use { rows ->
        if (!rows.next()) return null
        val page = Page()
        page.rebalance = rows.getBoolean(1)
        check(rows.getBoolean(14)) { "Poll requires READ COMMITTED on the primary." }
        if (member.topic.compacted) return compactPage(rows, member.topic, groupId, page, limit)
        var stopped = false
        do {
            val number = rows.getInt(2)
            if (rows.wasNull()) continue
            val p = TopicPartition(member.topic, number)
            val cursor = page.positions.getOrPut(p) {
                Cursor(rows.getLong(3), rows.getLong(4), fetched = rows.getLong(5))
            }
            val head = rows.getLong(6)
            if (cursor.fetched > head) {
                page.loss = DataLossException(groupId, p, cursor.fetched, head)
                stopped = true
                continue
            }
            if (stopped || rows.getObject(7) == null) continue
            val base = rows.getLong(8)
            val missing = rows.wasNull()
            val last = rows.getLong(9)
            val firstRow = cursor.fetched == rows.getLong(5)
            if (missing || base > cursor.fetched) {
                if (page.records.isEmpty()) {
                    page.expired = ExpiredMessagesException(groupId, p, cursor.fetched, if (missing) head else base)
                }
                stopped = true
                continue
            }
            check(firstRow || base == cursor.fetched) { "Overlapping log rows in $p at $base" }
            check(last in cursor.fetched until head) { "Invalid row end $last for $p" }
            page.rows++
            page.charge += rows.getInt(15)
            if (firstRow) page.records.add(ArrayDeque())
            val partition = page.records.last()
            rows.decodeLog(p, base, cursor.fetched, last, partition)
            cursor.fetched = last + 1
        } while (rows.next())
        page
    }
}

private fun ResultSet.elements(column: Int): Array<*> = getArray(column).array as Array<*>

internal fun ResultSet.decodeLog(
    p: TopicPartition,
    base: Long,
    from: Long,
    last: Long,
    partition: ArrayDeque<ConsumerRecord>,
) {
    val timestamp = getTimestamp(10).toInstant()
    val keys = elements(11)
    val values = elements(12)
    val headers = getArray(13)?.array as Array<*>?
    for (offset in from..last) {
        val i = (offset - base).toInt()
        partition.add(ConsumerRecord(p, offset, timestamp, keys[i] as ByteArray?,
            values[i] as ByteArray?, decodeHeaders(headers?.get(i) as String?)))
    }
}
