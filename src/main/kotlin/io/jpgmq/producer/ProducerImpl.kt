package io.jpgmq.producer

import io.jpgmq.admin.TopicConfig
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.internal.HeaderCodec
import io.jpgmq.internal.Naming
import io.jpgmq.internal.PartitionSelector
import io.jpgmq.otel.Instrumentation
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.StatusCode
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.withContext
import java.sql.Connection
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap

/**
 * Production implementation of [Producer].
 *
 * Thread safety: safe to share across coroutines. Each produce call acquires
 * a pooled connection, uses it for the full sequence (nextval → inflight → tx),
 * and returns it to the pool.
 *
 * Key invariants:
 *   - nextval() called outside transaction (offset gap on rollback is expected)
 *   - Inflight INSERT with auto-commit (immediately visible to all sessions)
 *   - Record INSERT + inflight DELETE inside a single transaction
 *   - autoCommit restored to true in finally block (always)
 */
class ProducerImpl(
    private val connectionManager: ConnectionManager,
    private val instrumentation: Instrumentation
) : Producer {

    private val producerId: String = UUID.randomUUID().toString()
    private val topicConfigCache = ConcurrentHashMap<String, TopicConfig>()

    override suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress =
        withContext(Dispatchers.IO) {
            val startNanos = System.nanoTime()
            val span = instrumentation.startProduceSpan(topicName)
            val scope = span.makeCurrent()
            try {
                val addr = connectionManager.withPooledConnection { conn ->
                    produceInternal(conn, topicName, record)
                }
                span.setAttribute(AttributeKey.longKey("jpgmq.partition"), addr.partitionNum.toLong())
                span.setAttribute(AttributeKey.longKey("jpgmq.offset"), addr.offset)
                addr
            } catch (e: Exception) {
                span.setStatus(StatusCode.ERROR, e.message ?: "produce failed")
                span.recordException(e)
                throw e
            } finally {
                scope.close()
                span.end()
                val durationMs = (System.nanoTime() - startNanos) / 1_000_000.0
                instrumentation.recordProducerLatency(durationMs, topicName)
            }
        }

    override suspend fun produceBatch(
        topicName: String,
        records: List<ProducerRecord>
    ): List<RecordAddress> {
        if (records.isEmpty()) return emptyList()

        return withContext(Dispatchers.IO) {
            val startNanos = System.nanoTime()
            val span = instrumentation.startProduceSpan(topicName)
            val scope = span.makeCurrent()
            try {
                connectionManager.withPooledConnection { conn ->
                    produceBatchInternal(conn, topicName, records)
                }
            } catch (e: Exception) {
                span.setStatus(StatusCode.ERROR, e.message ?: "produceBatch failed")
                span.recordException(e)
                throw e
            } finally {
                scope.close()
                span.end()
                val durationMs = (System.nanoTime() - startNanos) / 1_000_000.0
                instrumentation.recordProducerLatency(durationMs, topicName)
                instrumentation.recordBatchSize(records.size.toLong(), topicName)
            }
        }
    }

    override fun close() {
        topicConfigCache.clear()
    }

    // ─── Internal: Single Record ────────────────────────────────────────────────

    private fun produceInternal(
        conn: Connection,
        topicName: String,
        record: ProducerRecord
    ): RecordAddress {
        val config = resolveTopicConfig(conn, topicName)
        val selector = PartitionSelector(config.partitionCount)
        val partitionNum = selector.select(record.key)

        // 1. nextval — auto-commit (permanent, gap on rollback is expected)
        val offset = nextOffset(conn, topicName, partitionNum)

        // 2. INSERT inflight — auto-commit (immediately visible)
        insertInflight(conn, topicName, partitionNum, offset)

        // 3. Transaction: INSERT record + DELETE inflight
        conn.autoCommit = false
        try {
            insertRecord(conn, topicName, partitionNum, offset, record)

            // Inline compaction for compacted topics
            if (config.compacted && record.key != null) {
                deleteSupersededRecords(conn, topicName, partitionNum, record.key, offset)
            }

            deleteInflight(conn, topicName, partitionNum, offset)
            conn.commit()
        } catch (e: Exception) {
            conn.rollback()
            throw e
        } finally {
            conn.autoCommit = true
        }

        return RecordAddress(partitionNum, offset)
    }

    // ─── Internal: Batch ────────────────────────────────────────────────────────

    private fun produceBatchInternal(
        conn: Connection,
        topicName: String,
        records: List<ProducerRecord>
    ): List<RecordAddress> {
        val config = resolveTopicConfig(conn, topicName)
        val selector = PartitionSelector(config.partitionCount)

        // Assign partitions and acquire offsets (all outside transaction)
        data class Prepared(val partitionNum: Int, val offset: Long, val record: ProducerRecord)

        val prepared = records.map { record ->
            val partitionNum = selector.select(record.key)
            val offset = nextOffset(conn, topicName, partitionNum)
            Prepared(partitionNum, offset, record)
        }

        // Register inflight markers: one per partition at MIN offset
        val inflightByPartition = prepared
            .groupBy { it.partitionNum }
            .mapValues { (_, entries) -> entries.minOf { it.offset } }

        for ((partitionNum, minOffset) in inflightByPartition) {
            insertInflight(conn, topicName, partitionNum, minOffset)
        }

        // Transaction: INSERT all records + DELETE all inflights
        conn.autoCommit = false
        try {
            for (p in prepared) {
                insertRecord(conn, topicName, p.partitionNum, p.offset, p.record)

                // Inline compaction
                if (config.compacted && p.record.key != null) {
                    deleteSupersededRecords(conn, topicName, p.partitionNum, p.record.key, p.offset)
                }
            }

            for ((partitionNum, minOffset) in inflightByPartition) {
                deleteInflight(conn, topicName, partitionNum, minOffset)
            }

            conn.commit()
        } catch (e: Exception) {
            conn.rollback()
            throw e
        } finally {
            conn.autoCommit = true
        }

        return prepared.map { RecordAddress(it.partitionNum, it.offset) }
    }

    // ─── Topic Config Resolution ────────────────────────────────────────────────

    private fun resolveTopicConfig(conn: Connection, topicName: String): TopicConfig {
        return topicConfigCache.computeIfAbsent(topicName) {
            Naming.validateTopicName(topicName)
            conn.prepareStatement(
                "SELECT partition_count, compacted, retention_ms FROM pgmq_topics WHERE topic_name = ?"
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.executeQuery().use { rs ->
                    if (!rs.next()) {
                        throw IllegalStateException(
                            "Topic '$topicName' does not exist. Create it first via admin.createTopic()"
                        )
                    }
                    TopicConfig(
                        topicName = topicName,
                        partitionCount = rs.getInt("partition_count"),
                        compacted = rs.getBoolean("compacted"),
                        retentionMs = rs.getLong("retention_ms").let {
                            if (rs.wasNull()) null else it
                        }
                    )
                }
            }
        }
    }

    // ─── SQL Operations ─────────────────────────────────────────────────────────

    private fun nextOffset(conn: Connection, topicName: String, partitionNum: Int): Long {
        val seqName = Naming.offsetSequence(topicName, partitionNum)
        conn.prepareStatement("SELECT nextval(?::regclass)").use { stmt ->
            stmt.setString(1, seqName)
            stmt.executeQuery().use { rs ->
                rs.next()
                return rs.getLong(1)
            }
        }
    }

    private fun insertInflight(
        conn: Connection,
        topicName: String,
        partitionNum: Int,
        offset: Long
    ) {
        conn.prepareStatement(
            """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id)
               VALUES (?, ?, ?, ?)"""
        ).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            stmt.setLong(3, offset)
            stmt.setString(4, producerId)
            stmt.executeUpdate()
        }
    }

    private fun insertRecord(
        conn: Connection,
        topicName: String,
        partitionNum: Int,
        offset: Long,
        record: ProducerRecord
    ) {
        val tableName = Naming.partitionTable(topicName, partitionNum)
        val headersWithOtel = instrumentation.injectTraceContext(record.headers)
        val headersJson = HeaderCodec.toJson(headersWithOtel)

        conn.prepareStatement(
            """INSERT INTO "$tableName" (partition_num, "offset", key, value, headers)
               VALUES (?, ?, ?, ?, ?::jsonb)"""
        ).use { stmt ->
            stmt.setInt(1, partitionNum)
            stmt.setLong(2, offset)
            if (record.key != null) stmt.setBytes(3, record.key)
            else stmt.setNull(3, java.sql.Types.BINARY)
            if (record.value != null) stmt.setBytes(4, record.value)
            else stmt.setNull(4, java.sql.Types.BINARY)
            if (headersJson != null) stmt.setString(5, headersJson)
            else stmt.setNull(5, java.sql.Types.VARCHAR)
            stmt.executeUpdate()
        }
    }

    private fun deleteInflight(
        conn: Connection,
        topicName: String,
        partitionNum: Int,
        offset: Long
    ) {
        conn.prepareStatement(
            """DELETE FROM pgmq_inflight_offsets
               WHERE topic_name = ? AND partition_num = ? AND "offset" = ?"""
        ).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            stmt.setLong(3, offset)
            stmt.executeUpdate()
        }
    }

    private fun deleteSupersededRecords(
        conn: Connection,
        topicName: String,
        partitionNum: Int,
        key: ByteArray,
        currentOffset: Long
    ) {
        val tableName = Naming.partitionTable(topicName, partitionNum)
        conn.prepareStatement(
            """DELETE FROM "$tableName" WHERE key = ? AND "offset" < ?"""
        ).use { stmt ->
            stmt.setBytes(1, key)
            stmt.setLong(2, currentOffset)
            stmt.executeUpdate()
        }
    }
}


