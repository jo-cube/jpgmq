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
public class PublisherConfig private constructor(options: Options) {
    public constructor() : this(Options())
    public constructor(configure: Configure<Options> = Configure {}) :
        this(configure.options(Options()))

    /** Mutable defaults for the configuration block. Later changes do not affect the handle. */
    public class Options internal constructor() {
        /** Instance for this handle. Null selects the global instance at construction. */
        public var openTelemetry: OpenTelemetry? = null
        /** Try to add sampled trace context to messages without one. */
        public var traceHeaders: Boolean = true
        /** Participate in the automatic cleaner shared by this pool. */
        public var automaticCleanup: Boolean = true
        /** Limit partition waits and request cancellation per statement after this many whole milliseconds. Excludes checkout. */
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        /** Maximum concurrent shared publish statements on one partition of this publisher. Must be positive. */
        public var maxInFlightPerPartition: Int = 5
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

    internal val automaticCleanup = options.automaticCleanup
    internal val requestTimeout = options.requestTimeout
    /** Maximum concurrent shared publish statements per partition, including checkout and release. */
    internal val maxInFlightPerPartition = options.maxInFlightPerPartition
    internal val openTelemetry = options.openTelemetry
    internal val traceHeaders = options.traceHeaders
    internal val linger = options.linger
    internal val bufferMemory = options.bufferMemory
    internal val maxBlock = options.maxBlock
    internal val maxInFlightRequests = options.maxInFlightRequests
    internal val batchSize = options.batchSize

    init {
        requestTimeout.requestMillis()
        require(maxInFlightPerPartition > 0) { "maxInFlightPerPartition must be positive." }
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

internal abstract class Batch(val topic: Topic, val messages: ArrayList<Message> = ArrayList()) {
    val work = Work()
    var bytes = 0L
        protected set

    fun accepts(count: Int, charge: Long): Boolean =
        messages.size + count <= MAX_RECORDS && bytes + charge <= MAX_CALL_BYTES
}

internal class SendBatch(topic: Topic, private val waiting: Waiting? = null) : Batch(topic) {
    val started = System.nanoTime()
    var origins: MutableSet<SpanContext>? = null
        private set
    var readiness = Readiness.GATHERING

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
