package io.github.jocube.jpgmq

import java.sql.ResultSet
import java.sql.SQLException
import javax.sql.DataSource

// Scan one partition at a time in rotating order. Prove the last retained offset
// separately so a full page never looks like exhaustion. Only sort coordinates.
internal fun compactReadSql(id: Long): String = """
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
        SELECT a.partition_id AS p,a.generation AS g,a.position AS k,i.pos AS c,
               h.next_offset AS n,a.partition_id < ? AS wrapped,
               f.compacted_to AS f,f.forgotten_to AS h,f.expired_to AS d,
               a.started_at,CASE WHEN a.eligible THEN a.start_target END AS target,a.restarts,
               CASE WHEN i.pos<f.compacted_to THEN (
                   SELECT record_offset FROM jpgmq.latest_$id WHERE partition_id=a.partition_id
                   ORDER BY record_offset DESC LIMIT 1
               ) END AS tail
        FROM me JOIN jpgmq.assignments a USING (group_id,member_id)
        JOIN jpgmq.heads h ON h.topic_id=a.topic_id AND h.partition_id=a.partition_id
        JOIN jpgmq.floors f ON f.topic_id=a.topic_id AND f.partition_id=a.partition_id
        CROSS JOIN LATERAL (
            SELECT CASE WHEN generations[a.partition_id+1]=a.generation
                THEN offsets[a.partition_id+1] ELSE a.position END AS pos FROM input
        ) i
        WHERE a.topic_id=$id
    ), candidates AS (
        SELECT o.p,o.wrapped,x.*
        FROM (SELECT *,?::int AS cap FROM owned WHERE c<n ORDER BY wrapped,p) o
        CROSS JOIN LATERAL (
            WITH low AS MATERIALIZED (
                SELECT record_offset AS b,record_offset AS e,-1 AS slot,
                    greatest(64,octet_length(key)+coalesce(octet_length(value),0)+coalesce(octet_length(headers),0)) AS charge
                FROM jpgmq.latest_$id WHERE partition_id=o.p AND record_offset>=o.c AND record_offset<o.f
                ORDER BY record_offset LIMIT o.cap
            )
            TABLE low UNION ALL
            (SELECT base_offset,last_offset,slot::int,greatest(bytes,(last_offset-base_offset+1)::int*64)
             FROM jpgmq.log_$id WHERE partition_id=o.p AND last_offset>=greatest(o.c,o.f)
                 AND o.n>greatest(o.c,o.f)
             ORDER BY last_offset LIMIT o.cap-(SELECT count(*) FROM low))
            -- If the window includes this sentinel the log must have reached N.
            UNION ALL SELECT o.n,o.n,-2,0 WHERE o.n>greatest(o.c,o.f)
        ) x ORDER BY o.wrapped,o.p,x.e LIMIT ?
    ), sized AS (
        SELECT *,sum(charge) OVER (ORDER BY wrapped,p,e ROWS UNBOUNDED PRECEDING)-charge AS prior
        FROM candidates
    ), page AS MATERIALIZED (
        SELECT * FROM sized WHERE prior<?
    ), ordered AS (
        SELECT me.retry,o.*,s.slot,s.b,s.e,s.charge,
               row_number() OVER (PARTITION BY o.wrapped,o.p ORDER BY s.e)=1 AS initial
        FROM me LEFT JOIN owned o ON true LEFT JOIN page s ON o.p=s.p
        ORDER BY o.wrapped,o.p,s.e
    )
    SELECT o.retry,o.p,CASE WHEN initial THEN o.g END,CASE WHEN initial THEN o.k END,
           CASE WHEN initial THEN o.c END,CASE WHEN initial THEN o.n END,o.slot,
           CASE WHEN o.slot<>-1 THEN o.b END,o.e,g.appended_at,g.keys,g.vals,g.headers,
           NOT pg_is_in_recovery() AND current_setting('transaction_isolation')='read committed',o.charge,
           CASE WHEN initial THEN o.f END,CASE WHEN initial THEN o.h END,CASE WHEN initial THEN o.d END,
           CASE WHEN initial THEN o.started_at END,CASE WHEN initial THEN o.target END,
           CASE WHEN initial THEN o.restarts END,CASE WHEN initial THEN o.tail END,l.appended_at,l.key,l.value,l.headers
    FROM ordered o
    LEFT JOIN LATERAL (
        SELECT appended_at,key,value,headers FROM jpgmq.latest_$id
        WHERE o.slot=-1 AND partition_id=o.p AND record_offset=o.e LIMIT 1
    ) l ON true
    LEFT JOIN LATERAL (
        SELECT appended_at,keys,vals,headers FROM jpgmq.log_$id
        WHERE o.slot>=0 AND partition_id=o.p AND last_offset=o.e AND slot=o.slot LIMIT 1
    ) g ON true
    ORDER BY o.wrapped,o.p,o.e
""".trimIndent()

internal fun compactPage(rows: ResultSet, topic: Topic, group: String, page: Page, limit: Int): Page = with(rows) {
    var partition = -1
    var tail = -1L
    var head = 0L
    var start = 0L
    var records: ArrayDeque<ConsumerRecord>? = null
    do {
        val p = getInt(2)
        if (wasNull()) continue
        if (p != partition) {
            partition = p
            records = null
            head = getLong(6)
            start = getLong(5)
            val floor = getLong(16)
            val cursor = Cursor(getLong(3), getLong(4), fetched = start, floor = floor,
                target = getLong(20).takeUnless { wasNull() }, restarts = getLong(21))
            page.positions[p] = cursor
            if (start > head) page.loss = DataLossException(group, topic, p, start, head)
            if (limit == 0) continue
            val forgotten = getLong(17)
            val expired = getLong(18)
            if (expired > start || forgotten > maxOf(start, getLong(19))) {
                page.expired = ExpiredMessagesException(group, topic, p, start, maxOf(expired, forgotten))
            }
            tail = getLong(22).let { if (wasNull()) -1 else it }
            if (start > tail && start < floor) {
                cursor.fetched = floor
                cursor.skipTo = floor
            }
        }
        val slot = getInt(7)
        if (wasNull() || page.expired != null || page.loss != null) continue
        val cursor = page.positions.getValue(p)
        val base = getLong(8)
        val end = getLong(9)
        val next = cursor.fetched
        if (slot != -1 && (base > next || slot == -2 && next != head)) {
            page.hole = "${topic.config.name} partition $p missing log offset $next (next row $base, head $head)"
            return page
        }
        if (slot == -2) continue
        check(end in next until head) { "Invalid row end $end for partition $p" }
        val batch = records ?: ArrayDeque<ConsumerRecord>().also { records = it; page.records.add(it) }
        if (slot == -1) {
            check(end < cursor.floor && end <= tail)
            batch.add(ConsumerRecord(topic, p, end, getTimestamp(23).toInstant(), getBytes(24),
                getBytes(25), decodeHeaders(getString(26))))
            cursor.fetched = if (end == tail) cursor.floor else end + 1
        } else {
            check(base == next || base < next && next == start) { "Overlapping log rows in partition $p at $base" }
            decodeLog(topic, p, base, next, end, batch)
            cursor.fetched = end + 1
        }
        page.rows++
        page.charge += getInt(15)
    } while (next())
    page
}

// TRUNCATE may be visible to an earlier snapshot. Lock the partitioned parent
// and its children before taking a new READ COMMITTED statement snapshot.
internal fun DataSource.readWithRetry(member: Member, read: (java.sql.Connection) -> Page?): Page? {
    val page = borrow(read)
    if (page?.hole == null) return page
    return transaction { c ->
        c.createStatement().use { it.execute("LOCK TABLE jpgmq.log_${member.topic.id} IN ACCESS SHARE MODE") }
        read(c).also { again -> again?.hole?.let { throw SQLException(it) } }
    }
}
