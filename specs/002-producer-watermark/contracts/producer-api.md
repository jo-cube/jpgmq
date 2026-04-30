# Contract: Producer Interface

**Package**: `io.jpgmq.producer`  
**Type**: Kotlin interface (public API)

## Producer.kt

```kotlin
package io.jpgmq.producer

/**
 * Produces records to jpgmq topics.
 *
 * Thread safety: Implementations are thread-safe. A single Producer instance
 * can be shared across multiple coroutines/threads.
 *
 * Lifecycle: Obtained via JpgmqClient.producer(). Lightweight — caches topic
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
     *   1. nextval() — auto-commit (sequence advance permanent)
     *   2. INSERT inflight — auto-commit (immediately visible)
     *   3. BEGIN: INSERT record → [compaction DELETE] → DELETE inflight → COMMIT
     *   4. On failure: inflight marker persists (GC after 30s)
     */
    suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress

    /**
     * Produce a batch of records atomically in a single transaction.
     *
     * All records are committed together or fail together. Records may route
     * to different partitions — all are included in the same transaction.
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
```

## ProducerRecord.kt

```kotlin
package io.jpgmq.producer

/**
 * A record to be produced to a topic.
 *
 * @property key Partition routing key. Non-null: deterministic Murmur3 routing.
 *              Null: random partition assignment.
 * @property value Message payload. Null = tombstone (triggers compaction on compacted topics).
 * @property headers User-defined string metadata. Keys starting with "_otel_" are RESERVED.
 *
 * @throws IllegalArgumentException if any header key starts with "_otel_" (fail-fast).
 */
data class ProducerRecord(
    val key: ByteArray? = null,
    val value: ByteArray?,
    val headers: Map<String, String> = emptyMap()
) {
    init {
        require(headers.keys.none { it.startsWith("_otel_") }) {
            "Header keys with '_otel_' prefix are reserved for trace context propagation"
        }
    }

    // equals/hashCode use contentEquals for ByteArray fields
    override fun equals(other: Any?): Boolean {
        if (this === other) return true
        if (other !is ProducerRecord) return false
        return key.contentEquals(other.key) &&
               value.contentEquals(other.value) &&
               headers == other.headers
    }

    override fun hashCode(): Int {
        var result = key?.contentHashCode() ?: 0
        result = 31 * result + (value?.contentHashCode() ?: 0)
        result = 31 * result + headers.hashCode()
        return result
    }
}
```

## RecordAddress.kt

```kotlin
package io.jpgmq.producer

/**
 * The durable storage location of a produced record.
 *
 * @property partitionNum Zero-based partition index [0, partitionCount).
 * @property offset Monotonically increasing offset within the partition.
 *                  May have gaps due to rolled-back transactions (by design).
 */
data class RecordAddress(
    val partitionNum: Int,
    val offset: Long
)
```

## BatchAccumulator.kt

```kotlin
package io.jpgmq.producer

import kotlinx.coroutines.CoroutineScope
import kotlin.time.Duration

/**
 * Coroutine-based accumulator that buffers ProducerRecords and flushes
 * them as atomic batches via Producer.produceBatch().
 *
 * Flush triggers:
 *   - Buffer reaches maxBatchSize records, OR
 *   - lingerDuration elapses since the first record in the current batch
 *
 * Error handling:
 *   - Flush failures reported via onError callback.
 *   - Failed batch is dropped — retry is caller's responsibility.
 *   - No per-record granularity (batch is atomic).
 *
 * Lifecycle:
 *   - send() is thread-safe (Channel-backed).
 *   - close() stops accepting, flushes remaining, waits for completion.
 *   - After close(): send() throws ClosedSendChannelException.
 *   - Callers who need bounded shutdown: withTimeout { accumulator.close() }
 *
 * @param producer The underlying Producer to flush batches through.
 * @param topicName The topic all records are produced to.
 * @param maxBatchSize Maximum records per flush (default: 500).
 * @param lingerDuration Maximum wait before flushing partial batch (default: 5ms).
 * @param scope CoroutineScope for the drain loop (caller-provided).
 * @param onError Callback for batch flush failures: (exception, failedBatch).
 */
class BatchAccumulator(
    producer: Producer,
    topicName: String,
    maxBatchSize: Int = 500,
    lingerDuration: Duration = Duration.milliseconds(5),
    scope: CoroutineScope,
    onError: (Throwable, List<ProducerRecord>) -> Unit = { _, _ -> }
) {
    /** Add a record to the buffer. Suspends only if channel backpressure (UNLIMITED = never). */
    suspend fun send(record: ProducerRecord): Unit = TODO()

    /** Stop accepting, flush remaining, wait for drain loop to complete. Suspending. */
    suspend fun close(): Unit = TODO()
}
```
