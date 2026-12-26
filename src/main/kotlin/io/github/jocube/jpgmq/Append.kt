package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Types
import java.util.concurrent.atomic.AtomicInteger
import java.util.zip.CRC32C

private class Chunk(val partition: Int, val preceding: Int) {
    val messages = ArrayList<Message>()
    var bytes = 0
}

internal fun List<Message>.routes(next: AtomicInteger): IntArray {
    var sticky: Int? = null
    return IntArray(size) { i ->
        this[i].partition ?: sticky ?: Math.floorMod(next.getAndIncrement(), first().topic.config.partitions).also { sticky = it }
    }
}

internal class Append(records: List<Message>, private val routes: IntArray) {
    private val topic = records.first().topic
    private val chunks = mutableListOf<Chunk>()
    private val last = mutableMapOf<Int, Chunk>()

    init {
        records.forEachIndexed { index, message ->
            val partition = routes[index]
            val previous = last[partition]
            val row = if (previous == null || previous.messages.size == topic.rowLimit || previous.bytes + message.bytes > topic.rowBytes) {
                val preceding = if (previous == null) 0 else previous.preceding + previous.messages.size
                Chunk(partition, preceding).also { last[partition] = it; chunks.add(it) }
            } else previous
            row.messages.add(message)
            row.bytes += message.bytes
        }
    }

    fun execute(connection: Connection, query: (PreparedStatement) -> ResultSet, warn: () -> Unit): List<PublishedRecord> {
        val bases = mutableMapOf<Int, Long>()
        val sql = appendSql(topic.id, chunks.size, last.size > 1, topic.slots)
        connection.prepareStatement(sql).use { statement ->
            var parameter = 1
            // The last chunk already knows the full reservation for each head.
            if (last.size == 1) {
                statement.setInt(parameter++, routes[0])
                statement.setInt(parameter++, routes.size)
            } else {
                val partitions = IntArray(last.size)
                val counts = IntArray(last.size)
                last.values.forEachIndexed { index, chunk ->
                    partitions[index] = chunk.partition
                    counts[index] = chunk.preceding + chunk.messages.size
                }
                statement.setObject(parameter++, partitions, Types.ARRAY)
                statement.setObject(parameter++, counts, Types.ARRAY)
            }
            val crc = CRC32C()
            for (chunk in chunks) {
                val row = chunk.messages
                statement.setInt(parameter++, chunk.partition)
                statement.setInt(parameter++, chunk.preceding)
                statement.setInt(parameter++, chunk.bytes)
                statement.setObject(parameter++, Array(row.size) { row[it].key }, Types.ARRAY)
                statement.setObject(parameter++, Array(row.size) { row[it].value }, Types.ARRAY)
                if (row.any { it.headers != null }) {
                    statement.setObject(parameter++, Array(row.size) { row[it].headers }, Types.ARRAY)
                } else statement.setNull(parameter++, Types.ARRAY)
                if (topic.config.keyLookup) {
                    statement.setObject(parameter++, IntArray(row.size) {
                        crc.reset()
                        row[it].key?.let(crc::update)
                        crc.value.toInt()
                    }, Types.ARRAY)
                } else statement.setNull(parameter++, Types.ARRAY)
            }
            query(statement).use { rows ->
                while (rows.next()) {
                    if (rows.getBoolean(3)) warn()
                    bases[rows.getInt(1)] = rows.getLong(2)
                }
            }
        }
        return routes.map { partition ->
            val offset = bases.getValue(partition)
            bases[partition] = offset + 1
            PublishedRecord(topic, partition, offset)
        }
    }
}

internal fun appendSql(id: Long, count: Int, multiplePartitions: Boolean, slots: Int): String {
    val input = List(count) { "(?::int,?::int,?::int,?::pg_catalog.bytea[],?::pg_catalog.bytea[],?::pg_catalog.text[],?::int[])" }.joinToString()
    val want = if (!multiplePartitions) "VALUES (?::int, ?::int)" else """
        SELECT w.p, w.n FROM ROWS FROM (pg_catalog.unnest(?::int[]), pg_catalog.unnest(?::int[])) w(p,n)
        JOIN jpgmq.heads h ON h.topic_id = $id AND h.partition_id = w.p
        ORDER BY h.partition_id FOR NO KEY UPDATE OF h
    """
    // UPDATE already returns one row per head. Make that uniqueness visible
    // to the planner so it hashes the reservations, even with thousands of rows.
    val bases = if (multiplePartitions) "(SELECT DISTINCT ON (p) * FROM moved)" else "moved"
    return """
        WITH want(p,n) AS ($want), moved AS (
            UPDATE jpgmq.heads h SET next_offset = h.next_offset + w.n,
                first_append = coalesce(h.first_append, pg_catalog.clock_timestamp())
            FROM want w
            WHERE h.topic_id = $id AND h.partition_id = w.p
            RETURNING h.partition_id AS p, h.next_offset - w.n AS base, h.segment
        ), stored AS (
            INSERT INTO jpgmq.log_$id
                (slot, partition_id, base_offset, last_offset, bytes, keys, vals, headers, key_prints)
            SELECT m.segment OPERATOR(pg_catalog.%) $slots, i.p, m.base + i.preceding, m.base + i.preceding + pg_catalog.cardinality(i.keys) - 1,
                   i.bytes, i.keys, i.vals, i.headers, i.prints
            FROM (VALUES $input) i(p, preceding, bytes, keys, vals, headers, prints)
            JOIN $bases m USING (p)
            RETURNING 1
        ), checked AS MATERIALIZED (
            SELECT jpgmq.check_publish(pg_catalog.count(*), $count) AS async_commit FROM stored
        )
        SELECT m.p, m.base, c.async_commit FROM checked c LEFT JOIN moved m ON true
    """.trimIndent()
}
