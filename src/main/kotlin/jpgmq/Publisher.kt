package jpgmq

import java.sql.Connection
import java.sql.SQLException
import java.sql.Types
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

public class Publisher(private val dataSource: DataSource, private val topic: Topic) {
    private val nullKeyPartition = AtomicInteger(ThreadLocalRandom.current().nextInt(topic.config.partitionCount))

    public fun publish(record: PublishRecord): PublishedRecord = publish(listOf(record)).single()

    public fun publish(records: List<PublishRecord>): List<PublishedRecord> {
        if (records.isEmpty()) return emptyList()
        val groups = sortedMapOf<Int, MutableList<PreparedRecord>>()
        records.forEachIndexed { index, record ->
            require(!topic.config.compacted || record.key != null) { "Compacted topics require a non-null key." }
            val partition = record.partition ?: if (record.key == null) {
                nullKeyPartition.getAndAccumulate(topic.config.partitionCount) { current, bound ->
                    if (current == bound - 1) 0 else current + 1
                }
            } else {
                Integer.remainderUnsigned(murmur3(record.key), topic.config.partitionCount)
            }
            require(partition in 0 until topic.config.partitionCount) { "Invalid logical partition: $partition." }
            groups.getOrPut(partition) { ArrayList() }.add(PreparedRecord(index, partition, record, encodeHeaders(record.headers)))
        }

        val connection = try {
            dataSource.connection
        } catch (error: SQLException) {
            throw PublicationException(PublicationOutcome.NOT_COMMITTED, emptyList(), error)
        }
        var outcome = PublicationOutcome.NOT_COMMITTED
        var published: List<PublishedRecord> = emptyList()
        var failure: Throwable? = null
        try {
            connection.autoCommit = false
            val window = lockWindow(connection)
            val ranges = Jpgmq.reserveOffsets(connection, groups.mapKeys { TopicPartition(topic.id, it.key) }.mapValues { it.value.size })
            val results = arrayOfNulls<PublishedRecord>(records.size)
            val ordered = ArrayList<PreparedRecord>(records.size)
            for ((partition, group) in groups) {
                var offset = ranges.getValue(TopicPartition(topic.id, partition)).first
                for (entry in group) {
                    entry.offset = offset++
                    results[entry.index] = PublishedRecord(topic.id, partition, entry.offset)
                    ordered.add(entry)
                }
            }
            for (chunk in ordered.chunked(1024)) insert(connection, window, chunk)
            published = results.map { checkNotNull(it) }
            try {
                outcome = PublicationOutcome.UNKNOWN
                connection.commit()
                outcome = PublicationOutcome.COMMITTED
            } catch (error: SQLException) {
                val state = error.sqlState.orEmpty()
                if (state.startsWith("23") || (state.startsWith("40") && state != "40003")) {
                    outcome = PublicationOutcome.NOT_COMMITTED
                }
                throw error
            }
            return published
        } catch (error: Throwable) {
            try {
                connection.rollback()
            } catch (rollback: Throwable) {
                error.addSuppressed(rollback)
            }
            val reported = if (error is SQLException || (error is Exception && outcome == PublicationOutcome.UNKNOWN)) {
                PublicationException(outcome, if (outcome == PublicationOutcome.COMMITTED) published else emptyList(), error)
            } else {
                error
            }
            failure = reported
            throw reported
        } finally {
            try {
                connection.close()
            } catch (close: Exception) {
                val original = failure
                if (original != null) original.addSuppressed(close)
                else throw PublicationException(outcome, published, close)
            }
        }
    }

    private fun lockWindow(connection: Connection): Long = connection.prepareStatement(
        """
        SELECT active_window FROM jpgmq.topics
        WHERE id = ? AND name = ? AND partition_count = ? AND compacted = ?
          AND retention_millis IS NOT DISTINCT FROM ? FOR SHARE
        """.trimIndent(),
    ).use { statement ->
        statement.setLong(1, topic.id)
        statement.setString(2, topic.config.name)
        statement.setInt(3, topic.config.partitionCount)
        statement.setBoolean(4, topic.config.compacted)
        val retention = topic.config.retention?.toMillis()
        if (retention == null) statement.setNull(5, Types.BIGINT) else statement.setLong(5, retention)
        statement.executeQuery().use { result ->
            require(result.next()) { "Topic ${topic.id} is absent or its definition does not match this database." }
            result.getLong(1)
        }
    }

    private fun insert(connection: Connection, window: Long, records: List<PreparedRecord>) {
        val values = records.joinToString(", ") { "(?, ?, ?, ?, ?, ?)" }
        connection.prepareStatement(
            "INSERT INTO jpgmq.topic_${topic.id} (window_id, partition_id, record_offset, key, value, headers) VALUES $values",
        ).use { statement ->
            records.forEachIndexed { index, entry ->
                val parameter = index * 6
                statement.setLong(parameter + 1, window)
                statement.setInt(parameter + 2, entry.partition)
                statement.setLong(parameter + 3, entry.offset)
                statement.setBytes(parameter + 4, entry.record.key)
                statement.setBytes(parameter + 5, entry.record.value)
                statement.setBytes(parameter + 6, entry.headers)
            }
            val inserted = statement.executeUpdate()
            if (inserted != records.size) {
                throw SQLException("Expected ${records.size} inserted records; PostgreSQL reported $inserted.", "P0001")
            }
        }
    }

    private class PreparedRecord(val index: Int, val partition: Int, val record: PublishRecord, val headers: ByteArray) {
        var offset: Long = 0
    }
}
