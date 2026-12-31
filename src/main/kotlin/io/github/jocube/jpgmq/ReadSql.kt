package io.github.jocube.jpgmq

internal const val INDEXED_PLAN =
    "SELECT pg_catalog.set_config('enable_seqscan','off',true),pg_catalog.set_config('enable_bitmapscan','off',true);"

// Bound plan size and relation locks. Four default rings touch at most
// 32 log leaves, regardless of the length of the subscription.
internal const val TOPICS_PER_READ = 4

internal class ReadGroup(
    val topics: List<Topic>,
    private val onlyGroup: Boolean,
    private val carryBounds: Boolean = topics.any { it.compacted },
) {
    private val bases = buildMap {
        var index = 0
        for (topic in topics) {
            put(topic, index)
            index = Math.addExact(index, topic.config.partitions)
        }
    }
    val size = topics.sumOf { it.config.partitions }
    var first = 0
    val compact = topics.filter { it.compacted }
    val topicColumn = when {
        compact.isNotEmpty() -> 26
        carryBounds -> 18
        else -> 16
    }
    val sql = readSql()
    val prepared = INDEXED_PLAN + sql

    fun index(p: TopicPartition): Int? = bases[p.topic]?.plus(p.partition)

    private fun readSql(): String {
        if (topics.isEmpty()) return """
            $membership
            SELECT me.retry,a.partition_id,a.generation,a.position,h.next_offset,a.topic_id,$refusal,
                   f.compacted_to,CASE WHEN a.eligible THEN a.start_target END,a.next_member_id IS NOT NULL
            FROM me LEFT $assignmentJoin
            LEFT $headJoin
            $floorJoin
        """.trim()
        val single = onlyGroup && topics.size == 1
        val index = if (single) "a.partition_id" else bases.entries.joinToString(
            " ", "a.partition_id + CASE a.topic_id ", " END"
        ) { (topic, base) -> "WHEN ${topic.id} THEN $base" }
        // Even an idle compacted partition outside this group can have
        // restarted or changed hands while another group stays busy.
        val bounds = if (!carryBounds) "" else """
            ,f.compacted_to AS f,CASE WHEN a.eligible THEN a.start_target END AS target
        """
        val history = if (compact.isEmpty()) "" else """
            ,f.forgotten_to AS h,f.expired_to AS d,a.start_floor,
            CASE WHEN i.pos>=0 AND i.pos<f.compacted_to THEN CASE a.topic_id
            ${compact.joinToString(" ") { "WHEN ${it.id} THEN (SELECT record_offset FROM jpgmq.latest_${it.id} WHERE partition_id=a.partition_id ORDER BY record_offset DESC LIMIT 1)" }}
            END END AS tail
        """
        val candidates = topics.joinToString(" UNION ALL ") { topic ->
            val scan = if (topic.compacted) compactScan(topic.id) else timeScan(topic.id)
            if (single) scan else "SELECT * FROM ($scan) rows_for_topic WHERE o.t=${topic.id}"
        }
        val logs = topics.joinToString(" UNION ALL ") {
            """(SELECT appended_at,keys,vals,headers FROM jpgmq.log_${it.id}
                WHERE ${if (single) "" else "o.t=${it.id} AND "}o.slot>=0 AND partition_id=o.p
                AND last_offset=o.e AND slot=o.slot LIMIT 1)"""
        }
        val latest = if (compact.isEmpty()) "" else compact.joinToString(
            " UNION ALL ", "LEFT JOIN LATERAL (", ") l ON true"
        ) {
            """(SELECT appended_at,key,value,headers FROM jpgmq.latest_${it.id}
                WHERE o.t=${it.id} AND o.slot=-1 AND partition_id=o.p AND record_offset=o.e LIMIT 1)"""
        }
        // Return the proof only once per compacted partition.
        val initial = if (compact.isEmpty()) "" else
            ",pg_catalog.row_number() OVER (PARTITION BY o.wrapped,o.t,o.p ORDER BY s.e)=1 AS initial"
        fun fields(vararg names: String) = names.joinToString(",") {
            if (compact.isEmpty()) "o.$it" else "CASE WHEN initial THEN o.$it END"
        }
        val proof = when {
            compact.isNotEmpty() ->
                ",${fields("f","target","h","d","start_floor","tail")},l.appended_at,l.key,l.value,l.headers"
            carryBounds -> ",o.f,o.target"
            else -> ""
        }
        val topic = if (single) "" else ",o.t"
        // Every page row has an owner. FULL preserves empty owners and
        // requires a hash or merge join even when group statistics are stale.
        return """
            $membership, input AS (
                SELECT ?::bigint[] AS generations, ?::bigint[] AS offsets
            ), owned AS MATERIALIZED (
                SELECT a.topic_id AS t,a.partition_id AS p,a.generation AS g,a.position AS k,
                       i.pos AS c,h.next_offset AS n,j.idx < ? AS wrapped,
                       a.next_member_id IS NOT NULL AS leaving $bounds $history
                FROM me $assignmentJoin
                $headJoin
                ${if (carryBounds) floorJoin else ""}
                CROSS JOIN LATERAL (SELECT $index AS idx) j
                CROSS JOIN LATERAL (
                    SELECT CASE WHEN generations[j.idx+1]=a.generation THEN offsets[j.idx+1]
                                ELSE a.position END AS pos FROM input
                ) i
                ${if (single) "WHERE a.topic_id=${topics.single().id}" else ""}
            ), candidates AS (
                SELECT o.t,o.p,o.wrapped,x.*
                FROM (SELECT *,?::int AS cap FROM owned WHERE c>=0 AND c<n AND NOT leaving AND wrapped IS NOT NULL ORDER BY wrapped,t,p) o
                CROSS JOIN LATERAL ($candidates) x
                ORDER BY o.wrapped,o.t,o.p,x.e LIMIT ?
            ), sized AS (
                SELECT *,pg_catalog.sum(charge) OVER (ORDER BY wrapped,t,p,e ROWS UNBOUNDED PRECEDING)-charge AS prior
                FROM candidates
            ), page AS MATERIALIZED (
                SELECT * FROM sized WHERE prior<?
            ), ordered AS (
                SELECT me.retry,o.*,s.slot,s.b,s.e,s.charge $initial
                FROM me LEFT JOIN (owned o FULL JOIN page s ON (o.t,o.p)=(s.t,s.p)) ON true
                ORDER BY o.wrapped,o.t,o.p,s.e
            )
            SELECT o.retry,o.p,${fields("g","k","c","n")},CASE WHEN o.leaving THEN -4 ELSE o.slot END,CASE WHEN o.slot<>-1 THEN o.b END,o.e,
                   g.appended_at,g.keys,g.vals,g.headers,$refusal,o.charge $proof $topic
            FROM ordered o $latest LEFT JOIN LATERAL ($logs) g ON true
            ORDER BY o.wrapped,o.t,o.p,o.e
        """.trim()
    }
}

// A join filter can read every group's assignments before checking ownership.
private const val assignmentJoin = """JOIN LATERAL (
    SELECT * FROM jpgmq.assignments WHERE group_id=me.group_id AND member_id=me.member_id OFFSET 0
) a ON true"""

// Keep both key columns in the index probes, even when a whole
// topic or the member's assignments were estimated as one row.
private const val headJoin = """JOIN LATERAL (
    SELECT next_offset FROM jpgmq.heads WHERE topic_id=a.topic_id AND partition_id=a.partition_id LIMIT 1
) h ON true"""
private const val floorJoin = """LEFT JOIN LATERAL (
    SELECT compacted_to,forgotten_to,expired_to FROM jpgmq.floors
    WHERE topic_id=a.topic_id AND partition_id=a.partition_id LIMIT 1
) f ON true"""

private const val refusal = """CASE WHEN pg_catalog.pg_is_in_recovery() THEN 'standby'
    WHEN pg_catalog.current_setting('transaction_isolation')='read committed' THEN NULL
    ELSE pg_catalog.current_setting('transaction_isolation') END"""

private const val membership = """WITH me AS MATERIALIZED (
    SELECT m.group_id,m.member_id,CASE WHEN m.member_id IS NOT NULL THEN m.rebalance OR EXISTS (
        SELECT FROM jpgmq.members x WHERE x.group_id=v.g AND x.lease_until<=pg_catalog.statement_timestamp()
    ) END AS retry
    FROM (VALUES (?::bigint,?::pg_catalog.uuid)) v(g,id)
    LEFT JOIN jpgmq.members m ON m.group_id=v.g AND m.member_id=v.id
        AND m.lease_until>pg_catalog.statement_timestamp() AND m.server_started=pg_catalog.pg_postmaster_start_time()
)"""

// A missing candidate inside the window proves expiry up to the head.
private fun timeScan(id: Long): String = """
    SELECT l.base_offset AS b,l.last_offset AS e,coalesce(l.slot::int,-3) AS slot,
           greatest(l.bytes,(l.last_offset-l.base_offset+1)::int OPERATOR(pg_catalog.*) 64,0) AS charge
    FROM (VALUES (1)) v LEFT JOIN LATERAL (
        SELECT base_offset,last_offset,bytes,slot FROM jpgmq.log_$id
        WHERE partition_id=o.p AND last_offset>=o.c ORDER BY last_offset LIMIT o.cap
    ) l ON true
"""

private fun compactScan(id: Long): String = """
    WITH low AS MATERIALIZED (
        SELECT record_offset AS b,record_offset AS e,-1 AS slot,
            greatest(64,pg_catalog.octet_length(key)+coalesce(pg_catalog.octet_length(value),0)+coalesce(pg_catalog.octet_length(headers),0)) AS charge
        FROM jpgmq.latest_$id WHERE partition_id=o.p AND record_offset>=o.c AND record_offset<o.f
        ORDER BY record_offset LIMIT o.cap
    )
    TABLE low UNION ALL
    (SELECT base_offset,last_offset,slot::int,greatest(bytes,(last_offset-base_offset+1)::int OPERATOR(pg_catalog.*) 64)
     FROM jpgmq.log_$id WHERE partition_id=o.p AND last_offset>=greatest(o.c,o.f)
         AND o.n>greatest(o.c,o.f)
     ORDER BY last_offset LIMIT o.cap-(SELECT pg_catalog.count(*) FROM low))
    -- A sentinel in the byte window proves that the log reached N.
    UNION ALL SELECT o.n,o.n,-2,0 WHERE o.n>greatest(o.c,o.f)
"""
