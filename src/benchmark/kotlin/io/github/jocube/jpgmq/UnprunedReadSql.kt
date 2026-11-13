package io.github.jocube.jpgmq

// Reference SQL for before/after polling measurements; never used by the library.
internal fun unprunedReadSql(topicId: Long, compacted: Boolean = false): String {
    require(topicId > 0)
    if (compacted) return unprunedCompactedReadSql(topicId)
    return """
        WITH candidates AS MATERIALIZED (
            SELECT window_id, record_offset,
                   coalesce(octet_length(key), 0)::bigint + coalesce(octet_length(value), 0) + octet_length(headers) AS bytes
            FROM jpgmq.topic_$topicId
            WHERE partition_id = ? AND record_offset >= ?
            ORDER BY record_offset, window_id
            LIMIT ?
        ), sized AS (
            SELECT *, sum(bytes) OVER (ORDER BY record_offset, window_id ROWS UNBOUNDED PRECEDING) AS total,
                      row_number() OVER (ORDER BY record_offset, window_id) AS ordinal
            FROM candidates
        )
        SELECT r.record_offset, r.key, r.value, r.headers, r.appended_at, s.bytes
        FROM sized s
        CROSS JOIN LATERAL (
            SELECT record_offset, key, value, headers, appended_at
            FROM jpgmq.topic_$topicId
            WHERE partition_id = ? AND record_offset = s.record_offset AND window_id = s.window_id
        ) r
        WHERE s.total <= ? OR (s.ordinal = 1 AND ?)
        ORDER BY r.record_offset, s.window_id
    """.trimIndent()
}

// F and both sources belong to this statement snapshot. Never cache F between queries.
private fun unprunedCompactedReadSql(topic: Long, bounded: Boolean = false): String = """
    WITH args AS MATERIALIZED (
        SELECT ?::integer AS partition_id, ?::bigint AS cursor, ?::integer AS max_records,
               ?::integer AS payload_partition, ?::bigint AS max_bytes, ?::boolean AS oversized${if (bounded) ", ?::bigint AS end_offset" else ""}
    ), frontier AS MATERIALIZED (
        SELECT f.next_offset FROM jpgmq.compaction_frontiers f,args a
        WHERE f.topic_id=$topic AND f.partition_id=a.partition_id
    ), base_prefix AS MATERIALIZED (
        SELECT r.* FROM args a,frontier f CROSS JOIN LATERAL (
            SELECT NULL::bigint AS window_id,record_offset,
                   octet_length(key)::bigint+coalesce(octet_length(value),0)+octet_length(headers) AS bytes
            FROM jpgmq.compacted_$topic
            WHERE partition_id=a.partition_id AND record_offset>=a.cursor AND record_offset<f.next_offset${if (bounded) " AND record_offset<a.end_offset" else ""}
            ORDER BY record_offset LIMIT a.max_records
        ) r
    ), recent_prefix AS MATERIALIZED (
        SELECT r.* FROM args a,frontier f CROSS JOIN LATERAL (
            SELECT window_id,record_offset,
                   octet_length(key)::bigint+coalesce(octet_length(value),0)+octet_length(headers) AS bytes
            FROM jpgmq.topic_$topic
            WHERE partition_id=a.partition_id AND record_offset>=greatest(a.cursor,f.next_offset)${if (bounded) " AND record_offset<a.end_offset" else ""}
            ORDER BY record_offset,window_id LIMIT a.max_records
        ) r
    ), candidates AS MATERIALIZED (
        SELECT * FROM (SELECT * FROM base_prefix UNION ALL SELECT * FROM recent_prefix) merged
        ORDER BY record_offset LIMIT (SELECT max_records FROM args)
    ), sized AS (
        SELECT *,sum(bytes) OVER (ORDER BY record_offset ROWS UNBOUNDED PRECEDING) AS total,
                 row_number() OVER (ORDER BY record_offset) AS ordinal FROM candidates
    )
    SELECT r.record_offset,r.key,r.value,r.headers,r.appended_at,s.bytes
    FROM sized s,args a CROSS JOIN LATERAL (
        SELECT record_offset,key,value,headers,appended_at FROM jpgmq.compacted_$topic
        WHERE s.window_id IS NULL AND partition_id=a.payload_partition AND record_offset=s.record_offset
        UNION ALL
        SELECT record_offset,key,value,headers,appended_at FROM jpgmq.topic_$topic
        WHERE s.window_id IS NOT NULL AND partition_id=a.payload_partition AND record_offset=s.record_offset AND window_id=s.window_id
    ) r
    WHERE s.total<=a.max_bytes OR (s.ordinal=1 AND a.oversized)
    ORDER BY r.record_offset
""".trimIndent()
