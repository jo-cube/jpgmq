package io.jpgmq.producer

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlin.time.Duration
import kotlin.time.Duration.Companion.milliseconds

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
 */
class BatchAccumulator(
    private val producer: Producer,
    private val topicName: String,
    private val maxBatchSize: Int = 500,
    private val lingerDuration: Duration = 5.milliseconds,
    scope: CoroutineScope,
    private val onError: (Throwable, List<ProducerRecord>) -> Unit = { _, _ -> }
) {
    private val channel = Channel<ProducerRecord>(Channel.UNLIMITED)
    private val drainJob: Job

    init {
        drainJob = scope.launch {
            drainLoop()
        }
    }

    /** Add a record to the buffer. Suspends only if channel backpressure (UNLIMITED = never). */
    suspend fun send(record: ProducerRecord) {
        channel.send(record)
    }

    /** Stop accepting, flush remaining, wait for drain loop to complete. Suspending. */
    suspend fun close() {
        channel.close()
        drainJob.join()
    }

    private suspend fun drainLoop() {
        val buffer = mutableListOf<ProducerRecord>()

        while (true) {
            if (buffer.isEmpty()) {
                // Block until first record arrives or channel is closed
                val record = channel.receiveCatching().getOrNull() ?: break
                buffer.add(record)
            }

            // Drain channel with linger timeout — fill up to maxBatchSize
            val lingerDeadline = lingerDuration
            withTimeoutOrNull(lingerDeadline) {
                while (buffer.size < maxBatchSize) {
                    val record = channel.receiveCatching().getOrNull()
                    if (record != null) {
                        buffer.add(record)
                    } else {
                        // Channel closed — break inner, will flush below
                        break
                    }
                }
            }

            // Flush the buffer
            if (buffer.isNotEmpty()) {
                val batch = buffer.toList()
                buffer.clear()
                try {
                    producer.produceBatch(topicName, batch)
                } catch (e: CancellationException) {
                    throw e
                } catch (e: Throwable) {
                    onError(e, batch)
                }
            }

            // If channel is closed and exhausted, drain any remaining and exit
            if (channel.isClosedForReceive) {
                while (true) {
                    val record = channel.receiveCatching().getOrNull() ?: break
                    buffer.add(record)
                }
                if (buffer.isNotEmpty()) {
                    val batch = buffer.toList()
                    buffer.clear()
                    try {
                        producer.produceBatch(topicName, batch)
                    } catch (e: CancellationException) {
                        throw e
                    } catch (e: Throwable) {
                        onError(e, batch)
                    }
                }
                break
            }
        }
    }
}
