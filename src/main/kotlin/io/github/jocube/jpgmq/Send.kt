package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.trace.SpanContext
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/**
 * Publisher settings. Buffer limits apply only to send.
 * The block runs on this thread. Invalid settings throw [IllegalArgumentException].
 */
public class PublisherConfig @JvmOverloads constructor(
    configure: Configure<Options> = Configure {},
) {
    /** Mutable defaults for the configuration block. Later changes do not affect the handle. */
    public class Options internal constructor() {
        /** Instance for this handle. Null selects the global instance at construction. */
        public var openTelemetry: OpenTelemetry? = null
        /** Try to add sampled trace context to messages without one. */
        public var traceHeaders: Boolean = true
        /** Participate in the automatic cleaner shared by this pool. */
        public var automaticCleanup: Boolean = true
        /** Request cancellation per library statement after this many whole milliseconds. Excludes pool checkout. */
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        /** How long the oldest send can gather peers before its batch becomes ready. */
        public var linger: Duration = Duration.ofMillis(5)
        /** Total charged bytes for queued and in-flight sends, including 64 bytes per record. */
        public var bufferMemory: Long = 32L * MIB
        /** Maximum admission wait for buffer space. */
        public var maxBlock: Duration = Duration.ofMinutes(1)
        /** Maximum concurrent send statements across distinct topics. */
        public var maxInFlightRequests: Int = 2
        /** Charged byte target to wake an idle sender. Batches can grow until sealed. */
        public var batchSize: Int = 16 * 1024
    }

    /** Effective [Options.automaticCleanup]. */
    public val automaticCleanup: Boolean
    /** Effective [Options.requestTimeout]. */
    public val requestTimeout: Duration
    /** Effective [Options.openTelemetry]. */
    public val openTelemetry: OpenTelemetry?
    /** Effective [Options.traceHeaders]. */
    public val traceHeaders: Boolean
    /** Effective [Options.linger]. */
    public val linger: Duration
    /** Effective [Options.bufferMemory]. */
    public val bufferMemory: Long
    /** Effective [Options.maxBlock]. */
    public val maxBlock: Duration
    /** Effective [Options.maxInFlightRequests]. */
    public val maxInFlightRequests: Int
    /** Effective [Options.batchSize]. */
    public val batchSize: Int

    init {
        val options = configure.options(Options())
        automaticCleanup = options.automaticCleanup
        openTelemetry = options.openTelemetry
        traceHeaders = options.traceHeaders
        requestTimeout = options.requestTimeout
        requestTimeout.requestMillis()
        linger = options.linger
        bufferMemory = options.bufferMemory
        maxBlock = options.maxBlock
        batchSize = options.batchSize
        maxInFlightRequests = options.maxInFlightRequests
        require(maxInFlightRequests > 0) { "maxInFlightRequests must be positive." }
        require(bufferMemory > 0) { "bufferMemory must be positive." }
        require(batchSize in 1..MAX_CALL_BYTES) { "batchSize must be between 1 byte and 16 MiB." }
        require(linger.toNanos() >= 0 && maxBlock.toNanos() >= 0) { "Use nonnegative linger and maxBlock." }
    }
}

/** A read-only view of one position in a shared, irrevocable batch. */
public class SendFuture internal constructor(
    private val result: CompletableFuture<List<PublishedRecord>>,
    private val index: Int,
) : Future<PublishedRecord> {
    /** Always false. A caller cannot cancel other records in the batch. */
    public override fun cancel(mayInterruptIfRunning: Boolean): Boolean = false
    public override fun isCancelled(): Boolean = false
    public override fun isDone(): Boolean = result.isDone

    /** Wait without a deadline. Interruption leaves the write running. [ExecutionException] wraps storage failures. */
    @Throws(ExecutionException::class, InterruptedException::class)
    public override fun get(): PublishedRecord = result.get()[index]

    /** As for [get], but throws [TimeoutException] if the wait expires. The receipt remains valid. */
    @Throws(ExecutionException::class, InterruptedException::class, TimeoutException::class)
    public override fun get(timeout: Long, unit: TimeUnit): PublishedRecord = result.get(timeout, unit)[index]

    /** Observe on an independent virtual thread. Cancelling this stage leaves the write and other observers alone. */
    public fun toCompletableFuture(): CompletableFuture<PublishedRecord> {
        val observer = CompletableFuture<PublishedRecord>()
        result.whenComplete { records, failure ->
            try {
                val stored = if (failure == null) records[index] else null
                Thread.startVirtualThread {
                    if (failure == null) observer.complete(stored) else observer.completeExceptionally(failure)
                }
            } catch (error: Throwable) {
                // No observer thread started. Do not leave an independent future pending.
                observer.completeExceptionally(error)
            }
        }
        return observer
    }
}

internal enum class Readiness { GATHERING, TARGET, READY }

internal class Batch(val topic: Topic, private val waiting: Waiting? = null) {
    val started = System.nanoTime()
    var origins: MutableSet<SpanContext>? = null
        private set
    val work = Work()
    val messages = ArrayList<Message>()
    var bytes = 0L
    var readiness = Readiness.GATHERING

    fun accepts(message: Message): Boolean =
        messages.size < MAX_RECORDS && bytes + message.charge <= MAX_CALL_BYTES

    fun add(message: Message): SendFuture {
        messages.add(message)
        bytes += message.charge
        waiting?.add(1, message.charge)
        return SendFuture(work.result, messages.lastIndex)
    }

    fun link(origin: SpanContext) {
        val links = origins ?: HashSet<SpanContext>().also { origins = it }
        if (links.size < MAX_LINKS) links.add(origin)
    }

    fun leave() {
        waiting?.add(-messages.size, -bytes)
    }
}

// Charge even empty records, bounding both memory and admission count.
internal val Message.charge: Long get() = bytes.toLong() + 64
