package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

internal data class ReadLimits(val maxRecords: Int = 256, val maxBytes: Long = 1024 * 1024) {
    init {
        require(maxRecords in 1..10_000) { "maxRecords must be between 1 and 10,000." }
        require(maxBytes in 1..64L * 1024 * 1024) { "maxBytes must be between 1 and 64 MiB." }
    }
}

internal typealias StoredRecord = ConsumerRecord

internal data class ReadBatch(val records: List<StoredRecord>, val nextOffset: Long, val bytes: Long)

// One read at a time; close may be called from another thread to cancel an active query.
internal class PartitionReader(private val dataSource: DataSource, private val topic: Topic) : AutoCloseable {
    private val sql = readSql(topic.id, topic.config.compacted)
    private val bootstrapSql = if (topic.config.compacted) compactedReadSql(topic.id, true) else null
    private val closed = AtomicBoolean()
    private val reading = AtomicBoolean()
    // A consumer supplies its own cancellable loan. Standalone reads and polls
    // borrow here so their cancellation also drains before the pool sees close.
    private val standalone = lazy { ConnectionLoans(dataSource, ::checkCancelled) }

    @JvmSynthetic
    fun <T> withConnection(action: (Connection) -> T): T = try {
        standalone.value.connection.use(action)
    } catch (error: SQLException) {
        // Abort can interrupt setup or commit as well as the read itself.
        checkCancelled()
        throw error
    }

    @JvmSynthetic
    fun read(partition: Int, offset: Long, limits: ReadLimits = ReadLimits(), allowOversized: Boolean = true): ReadBatch {
        require(partition in 0 until topic.config.partitionCount) { "Invalid logical partition: $partition." }
        require(offset >= 0) { "Offset must not be negative." }
        checkCancelled()
        return withConnection { connection ->
            require(connection.autoCommit) { "Reads require clean auto-commit connections." }
            connection.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
            connection.autoCommit = false
            try {
                read(connection, partition, offset, limits, allowOversized).also { connection.commit() }
            } catch (error: Throwable) {
                try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
                throw error
            }
        }
    }

    // The consumer holds its ownership lock on this same connection through read completion.
    @JvmSynthetic
    fun read(connection: Connection, partition: Int, offset: Long, limits: ReadLimits, allowOversized: Boolean = true): ReadBatch {
        require(partition in 0 until topic.config.partitionCount) { "Invalid logical partition: $partition." }
        require(offset >= 0) { "Offset must not be negative." }
        val windows = validate(connection, mapOf(partition to offset))
        return readLocked(connection, partition, offset, windows.getValue(partition), limits, allowOversized)
    }

    @JvmSynthetic
    fun validate(connection: Connection, positions: Map<Int, Long>, bootstrapGroupId: Long? = null): Map<Int, Long> {
        checkCancelled()
        try {
            return if (bootstrapGroupId == null) ReplayFloors.forTopic(connection, topic.id, positions, ::track)
            else ReplayFloors.forGroup(connection, bootstrapGroupId, positions, ::track, readWindows = true)
        }
        catch (error: SQLException) { checkCancelled(); throw error }
    }

    private fun track(statement: PreparedStatement?) {
        if (statement == null) reading.set(false) else {
            checkCancelled()
            check(reading.compareAndSet(false, true)) { "Concurrent reads on the same reader are not supported." }
        }
    }

    // Caller has validated and share-locked this partition's floor in the same transaction.
    @JvmSynthetic
    fun readLocked(connection: Connection, partition: Int, offset: Long, firstWindow: Long, limits: ReadLimits, allowOversized: Boolean, endOffset: Long? = null): ReadBatch {
        checkCancelled()
        return connection.prepareStatement(if (endOffset == null) sql else checkNotNull(bootstrapSql)).use { statement ->
            statement.queryTimeout = 5
            statement.setInt(1, partition)
            statement.setLong(2, offset)
            if (topic.config.compacted) {
                statement.setInt(3, limits.maxRecords)
                statement.setInt(4, partition)
                statement.setLong(5, limits.maxBytes)
                statement.setBoolean(6, allowOversized)
                statement.setLong(7, firstWindow)
                if (endOffset != null) statement.setLong(8, endOffset)
            } else {
                statement.setLong(3, firstWindow)
                statement.setInt(4, limits.maxRecords)
                statement.setInt(5, partition)
                statement.setLong(6, firstWindow)
                statement.setLong(7, limits.maxBytes)
                statement.setBoolean(8, allowOversized)
            }
            track(statement)
            try {
                statement.executeQuery().use { rows ->
                    val records = ArrayList<StoredRecord>()
                    var nextOffset = offset
                    var bytes = 0L
                    while (rows.next()) {
                        checkCancelled()
                        val current = rows.getLong(1)
                        check(current >= nextOffset && current < Long.MAX_VALUE) { "Invalid stored offset order." }
                        val headers = try {
                            decodeHeaders(rows.getBytes(4))
                        } catch (failure: IllegalArgumentException) {
                            throw SQLException("Invalid headers at topic ${topic.id}, partition $partition, offset $current.", "22000", failure)
                        }
                        records.add(StoredRecord(
                            topic.id, partition, current, rows.getBytes(2), rows.getBytes(3), headers,
                            rows.getTimestamp(5).toInstant(),
                        ))
                        bytes = Math.addExact(bytes, rows.getLong(6))
                        nextOffset = current + 1
                    }
                    checkCancelled()
                    ReadBatch(records, nextOffset, bytes)
                }
            } catch (failure: SQLException) {
                checkCancelled()
                throw failure
            } finally {
                track(null)
            }
        }
    }

    private fun checkCancelled() {
        if (closed.get()) throw CancellationException("Reader is closed.")
        if (Thread.currentThread().isInterrupted) throw InterruptedException("Read interrupted.")
    }

    override fun close() {
        closed.set(true)
        if (standalone.isInitialized()) standalone.value.abort()
    }
}

// Size only the bounded candidate prefix before fetching payloads. Both phases share one snapshot.
// An otherwise empty poll may return one oversized record; nonempty polls defer its payload fetch.
// OFFSET 0 prevents the payload LATERAL from flattening into a scan of the whole parent.
internal fun readSql(topicId: Long, compacted: Boolean = false): String {
    require(topicId > 0)
    if (compacted) return compactedReadSql(topicId)
    return """
        WITH candidates AS MATERIALIZED (
            SELECT window_id, record_offset,
                   coalesce(octet_length(key), 0)::bigint + coalesce(octet_length(value), 0) + octet_length(headers) AS bytes
            FROM jpgmq.topic_$topicId
            WHERE partition_id = ? AND record_offset >= ? AND window_id >= ?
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
            WHERE partition_id = ? AND record_offset = s.record_offset AND window_id = s.window_id AND window_id >= ?
            OFFSET 0
        ) r
        WHERE s.total <= ? OR (s.ordinal = 1 AND ?)
        ORDER BY r.record_offset, s.window_id
    """.trimIndent()
}

// F and both sources belong to this statement snapshot. Never cache F between queries.
// Inline parameter aliases so both raw references can prune at planning/startup time.
private fun compactedReadSql(topic: Long, bounded: Boolean = false): String = """
    WITH args AS NOT MATERIALIZED (
        SELECT ?::integer AS partition_id, ?::bigint AS cursor, ?::integer AS max_records,
               ?::integer AS payload_partition, ?::bigint AS max_bytes, ?::boolean AS oversized,
               ?::bigint AS first_window${if (bounded) ", ?::bigint AS end_offset" else ""}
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
            WHERE partition_id=a.partition_id AND record_offset>=greatest(a.cursor,f.next_offset)
              AND window_id>=a.first_window${if (bounded) " AND record_offset<a.end_offset" else ""}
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
        WHERE s.window_id IS NOT NULL AND partition_id=a.payload_partition AND record_offset=s.record_offset
          AND window_id=s.window_id AND window_id>=a.first_window
        OFFSET 0
    ) r
    WHERE s.total<=a.max_bytes OR (s.ordinal=1 AND a.oversized)
    ORDER BY r.record_offset
""".trimIndent()
