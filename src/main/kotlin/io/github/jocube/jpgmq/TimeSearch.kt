package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.SQLException
import java.sql.Types
import java.time.Instant

// Stored times have whole microseconds. Round up, or a message stored just
// before the wanted time would be found. Within these 285 years around 1970
// PostgreSQL's interval arithmetic is exact.
private val searchable = Instant.ofEpochSecond(-9_000_000_000)..Instant.ofEpochSecond(9_000_000_000)

private fun Instant.micros(): Long = coerceIn(searchable).let { it.epochSecond * 1_000_000 + (it.nano + 999) / 1000 }

internal fun searchTimes(c: Connection, wanted: Map<TopicPartition, Instant>): Map<TopicPartition, OffsetAndTimestamp?> =
    c.prepareStatement("""
        SELECT w.name,o.partition,o."offset",o."time" FROM (
            SELECT name,pg_catalog.array_agg(p) AS parts,pg_catalog.array_agg(timestamp with time zone 'epoch' + (t OPERATOR(pg_catalog.*) interval '1 microsecond')) AS times
            FROM ROWS FROM (pg_catalog.unnest(?::pg_catalog.text[]), pg_catalog.unnest(?::int[]), pg_catalog.unnest(?::bigint[])) u(name,p,t) GROUP BY name
        ) w CROSS JOIN LATERAL jpgmq.offsets_for_times(w.name,w.parts,w.times) o
        WHERE NOT pg_catalog.pg_is_in_recovery()
    """).use { s ->
        val partitions = wanted.keys.toList()
        s.setObject(1, partitions.map { it.topic.config.name }.toTypedArray(), Types.ARRAY)
        s.setObject(2, partitions.map { it.partition }.toIntArray(), Types.ARRAY)
        s.setObject(3, partitions.map { wanted.getValue(it).micros() }.toLongArray(), Types.ARRAY)
        val topics = partitions.associate { it.topic.config.name to it.topic }
        s.executeQuery().use { rows ->
            buildMap {
                while (rows.next()) {
                    val p = TopicPartition(topics.getValue(rows.getString(1)), rows.getInt(2))
                    put(p, rows.getTimestamp(4)?.let { OffsetAndTimestamp(rows.getLong(3), it.toInstant()) })
                }
                if (size != partitions.size) throw SQLException("Missing head or standby server.")
            }
        }
    }
