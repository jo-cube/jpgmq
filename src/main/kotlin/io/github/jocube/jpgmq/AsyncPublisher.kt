package io.github.jocube.jpgmq

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.flow.MutableStateFlow
import kotlinx.coroutines.flow.first
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.sync.Mutex
import kotlinx.coroutines.sync.withLock
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeoutOrNull
import java.nio.charset.StandardCharsets
import java.sql.SQLException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource
import kotlin.coroutines.EmptyCoroutineContext

public class AsyncPublisher(
    dataSource: DataSource,
    private val topic: Topic,
    private val config: AsyncPublisherConfig = AsyncPublisherConfig(),
    scope: CoroutineScope? = null,
) : AutoCloseable {
    private val lifecycle = SupervisorJob(scope?.coroutineContext?.get(Job))
    private val workerScope = CoroutineScope((scope?.coroutineContext ?: EmptyCoroutineContext) + Dispatchers.IO + lifecycle)
    private val mutex = Mutex()
    private val changed = MutableStateFlow(0L)
    private val wakeup = Channel<Unit>(Channel.CONFLATED)
    private val aborted = AtomicReference<Throwable?>()
    private val finished = AtomicBoolean()
    private val connections = ConnectionLoans(dataSource) {
        val reason = aborted.get()
        if (reason != null || !lifecycle.isActive) {
            throw SQLException("Asynchronous publishing was aborted before this operation.", "57014", reason)
        }
    }
    private val publisher = Publisher(connections, topic)
    private val propagateRoots = Telemetry.enabled
    private val queue = ArrayDeque<Entry>()
    private var accepting = true
    private var acceptedSequence = 0L
    private var finishedSequence = 0L
    private var failedSequence = Long.MAX_VALUE
    private var flushThrough = 0L
    private var usedRecords = 0
    private var usedBytes = 0L
    private var queuedBytes = 0L
    @Volatile public var failure: Throwable? = null
        private set
    public val isClosed: Boolean get() = finished.get()
    private val cancellation: Job
    private val worker: Job

    init {
        lifecycle.ensureActive()
        cancellation = workerScope.launch(start = CoroutineStart.UNDISPATCHED) {
            try { awaitCancellation() } finally {
                withContext(NonCancellable) {
                    if (!finished.get()) {
                        aborted.compareAndSet(null, CancellationException("Async publisher scope was cancelled."))
                        mutex.withLock { accepting = false; notifyChanged() }
                        wakeup.trySend(Unit)
                        connections.abort()
                    }
                }
            }
        }
        worker = workerScope.launch(start = CoroutineStart.UNDISPATCHED) { work() }
    }

    /** Returns after bounded admission. Borrow record buffers until this receipt settles. */
    public suspend fun submit(record: PublishRecord): PendingPublication {
        require(!topic.config.compacted || record.key != null) { "Compacted topics require a non-null key." }
        require(record.partition == null || record.partition in 0 until topic.config.partitionCount) { "Invalid logical partition." }
        val traced = Telemetry.captured(record)
        val bytes = recordBytes(traced) + if (propagateRoots) Telemetry.rootBytes(traced) else 0
        require(bytes <= config.maxBufferedBytes) { "Record exceeds maxBufferedBytes; it was not accepted." }
        while (true) {
            currentCoroutineContext().ensureActive()
            val version = mutex.withLock {
                currentCoroutineContext().ensureActive()
                if (!accepting || !lifecycle.isActive || aborted.get() != null) {
                    throw IllegalStateException("Async publisher is closing or failed; the record was not accepted.", failure ?: aborted.get())
                }
                if (usedRecords < config.maxBufferedRecords && bytes <= config.maxBufferedBytes - usedBytes) {
                    val pending = PendingPublication()
                    acceptedSequence = Math.incrementExact(acceptedSequence)
                    queue.addLast(Entry(acceptedSequence, traced, bytes, System.nanoTime(), pending))
                    usedRecords++; usedBytes += bytes; queuedBytes += bytes
                    wakeup.trySend(Unit)
                    return pending // No cancellation point after acceptance.
                }
                changed.value
            }
            changed.first { it != version }
        }
    }

    /** Waits for records accepted before this call to settle; it never retries failed commits. */
    public suspend fun flush() {
        val target = mutex.withLock {
            flushThrough = maxOf(flushThrough, acceptedSequence)
            wakeup.trySend(Unit)
            acceptedSequence
        }
        while (true) {
            val version = mutex.withLock {
                if (finishedSequence >= target) {
                    if (failure != null && failedSequence <= target) throw checkNotNull(failure)
                    return
                }
                changed.value
            }
            changed.first { it != version }
        }
    }

    /** Stops accepting, drains accepted records, and waits for both lifecycle jobs. */
    public suspend fun shutdown() {
        mutex.withLock { accepting = false; notifyChanged() }
        wakeup.trySend(Unit)
        worker.join(); cancellation.join()
        failure?.let { throw it }
    }

    /** Cancels queued work and requests JDBC cancellation; in-flight outcomes remain explicit. */
    public suspend fun abort() {
        aborted.compareAndSet(null, CancellationException("Async publisher was aborted."))
        lifecycle.cancel()
        withContext(NonCancellable) { worker.join(); cancellation.join() }
    }

    override fun close() { runBlocking { shutdown() } }

    private suspend fun work() {
        var active: List<Entry>? = null
        var stoppedBy: Throwable? = null
        try {
            while (true) {
                currentCoroutineContext().ensureActive()
                val next = mutex.withLock { next() }
                if (next.done) break
                val batch = next.entries
                if (batch == null) {
                    if (next.waitNanos == Long.MAX_VALUE) wakeup.receive()
                    else withTimeoutOrNull(maxOf(1, (next.waitNanos + 999_999) / 1_000_000)) { wakeup.receive() }
                    continue
                }
                active = batch
                // Keep the actual JDBC outcome even when the lifecycle is cancelled during commit.
                withContext(NonCancellable) {
                    publish(batch)
                    active = null
                }
                if (failure != null) break
            }
        } catch (error: Throwable) {
            stoppedBy = error
        } finally {
            withContext(NonCancellable) {
                active?.let { batch ->
                    val error = PublicationException(PublicationOutcome.UNKNOWN, emptyList(), stoppedBy ?: IllegalStateException("Incomplete publishing operation"))
                    failBatch(batch, error)
                    release(batch)
                }
                val remaining = mutex.withLock {
                    accepting = false
                    queue.toList().also { queue.clear(); queuedBytes = 0 }
                }
                if (remaining.isNotEmpty()) {
                    Telemetry.unattempted(remaining.size)
                    // These records never reached JDBC. Do not inherit an ambiguous SQLState
                    // from an earlier failed batch and misclassify their known non-publication.
                    val reason = IllegalStateException("Accepted record was not attempted because the async publisher stopped.",
                        failure ?: aborted.get() ?: stoppedBy)
                    val error = PublicationException(PublicationOutcome.NOT_COMMITTED, emptyList(), reason)
                    failBatch(remaining, error)
                    release(remaining)
                }
                mutex.withLock { notifyChanged() }
                finished.set(true)
                wakeup.close()
                lifecycle.cancel()
            }
        }
    }

    private fun next(): Next {
        if (queue.isEmpty()) return Next(done = !accepting)
        val oldest = queue.first()
        val remaining = config.linger.toNanos() - (System.nanoTime() - oldest.enqueuedAt)
        val ready = !accepting || flushThrough >= oldest.sequence || queue.size >= config.maxBatchRecords ||
            queuedBytes >= config.maxBatchBytes || remaining <= 0
        if (!ready) return Next(waitNanos = remaining)
        val entries = ArrayList<Entry>(minOf(queue.size, config.maxBatchRecords))
        var bytes = 0L
        while (queue.isNotEmpty() && entries.size < config.maxBatchRecords) {
            val candidate = queue.first()
            if (entries.isNotEmpty() && candidate.bytes > config.maxBatchBytes - bytes) break
            entries.add(queue.removeFirst()); bytes += candidate.bytes; queuedBytes -= candidate.bytes
            if (bytes >= config.maxBatchBytes) break // An oversized first record publishes alone.
        }
        return Next(entries)
    }

    private suspend fun publish(batch: List<Entry>) {
        Telemetry.buffered(batch.size, batch.sumOf { it.bytes }, batch.first().enqueuedAt)
        try {
            val results = publisher.publishCaptured(batch.map { it.record }, propagateRoots)
            batch.forEachIndexed { index, entry -> entry.pending.result.complete(results[index]) }
        } catch (error: Throwable) {
            val classified = if (error is PublicationException) error else PublicationException(PublicationOutcome.UNKNOWN, emptyList(), error)
            failBatch(batch, classified)
        }
        release(batch)
    }

    private suspend fun failBatch(batch: List<Entry>, error: PublicationException) {
        mutex.withLock {
            if (failure == null) { failure = error; failedSequence = batch.first().sequence }
            accepting = false
        }
        batch.forEachIndexed { index, entry ->
            val ownResult = if (error.outcome == PublicationOutcome.COMMITTED) listOf(error.records[index]) else emptyList()
            entry.pending.result.completeExceptionally(PublicationException(error.outcome, ownResult, error))
        }
    }

    private suspend fun release(batch: List<Entry>) = mutex.withLock {
        usedRecords -= batch.size
        usedBytes -= batch.sumOf { it.bytes }
        finishedSequence = batch.last().sequence
        notifyChanged()
    }

    private fun notifyChanged() { changed.value = changed.value + 1 }
    private class Entry(val sequence: Long, val record: PublishRecord, val bytes: Long, val enqueuedAt: Long, val pending: PendingPublication)
    private class Next(val entries: List<Entry>? = null, val waitNanos: Long = Long.MAX_VALUE, val done: Boolean = false)
}

private fun recordBytes(record: PublishRecord): Long {
    var headers = 5L
    for (header in record.headers) {
        require(StandardCharsets.UTF_8.newEncoder().canEncode(header.name)) { "Header names must be valid UTF-8." }
        headers = Math.addExact(headers, 8L + header.name.toByteArray(StandardCharsets.UTF_8).size + header.value.size)
    }
    require(headers <= Int.MAX_VALUE) { "Encoded headers exceed the JVM array limit." }
    return headers + (record.key?.size ?: 0).toLong() + (record.value?.size ?: 0).toLong()
}
