package io.jpgmq.producer

/**
 * Produces records to jpgmq topics.
 *
 * Thread safety: Implementations are thread-safe. A single Producer instance
 * can be shared across multiple coroutines/threads.
 *
 * Lifecycle: Obtained via JpgmqClient.producer(). Lightweight -- caches topic
 * config internally. close() releases only internal state (no connection ownership).
 */
interface Producer : AutoCloseable {

    /**
     * Produce a single record to the specified topic.
     *
     * @param topicName The topic to produce to. Must already exist (via createTopic).
     * @param record The record to produce (key, value, headers).
     * @return RecordAddress indicating the partition and offset where stored.
     *
     * @throws IllegalStateException if topic does not exist in pgmq_topics.
     * @throws java.sql.SQLException on database errors (caller should retry).
     *
     * Transaction semantics:
     *   1. nextval() -- auto-commit (sequence advance permanent)
     *   2. INSERT inflight -- auto-commit (immediately visible)
     *   3. BEGIN: INSERT record -> [compaction DELETE] -> DELETE inflight -> COMMIT
     *   4. On failure: inflight marker persists (GC after 30s)
     */
    suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress

    /**
     * Produce a batch of records atomically in a single transaction.
     *
     * All records are committed together or fail together. Records may route
     * to different partitions -- all are included in the same transaction.
     *
     * @param topicName The topic to produce to. Must already exist.
     * @param records The records to produce. Empty list returns empty list immediately.
     * @return List of RecordAddress in same order as input records.
     *
     * @throws IllegalStateException if topic does not exist.
     * @throws java.sql.SQLException on database errors (entire batch fails).
     *
     * Inflight strategy: One entry per partition touched, using MIN offset
     * for that partition. Blocks consumer reads for all offsets in the batch.
     */
    suspend fun produceBatch(topicName: String, records: List<ProducerRecord>): List<RecordAddress>
}
