package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.trace.SpanContext
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

public class PublisherConfig @JvmOverloads constructor(
    configure: Configure<Options> = Configure {},
) {
    public val automaticCleanup: Boolean
    public val requestTimeout: Duration
    public val openTelemetry: OpenTelemetry?
    public val traceHeaders: Boolean
    public class Options internal constructor() {
        /** The instance for spans and metrics. Null takes the global one when the publisher is created. */
        public var openTelemetry: OpenTelemetry? = null
        /** Store the trace of a sampled call in the headers of its messages. */
        public var traceHeaders: Boolean = true
        public var automaticCleanup: Boolean = true
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        public var linger: Duration = Duration.ofMillis(5)
        public var bufferMemory: Long = 32L * MIB
        public var maxBlock: Duration = Duration.ofMinutes(1)
        public var maxInFlightRequests: Int = 2
        public var batchSize: Int = 16 * 1024
    }

    public val linger: Duration
    public val bufferMemory: Long
    public val maxBlock: Duration
    public val maxInFlightRequests: Int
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
        require(bufferMemory > 0 && batchSize in 1..MAX_CALL_BYTES)
        require(linger.toNanos() >= 0 && maxBlock.toNanos() >= 0)
    }
}

/** A read-only view of one position in a shared, irrevocable batch. */
public class SendFuture internal constructor(
    private val result: CompletableFuture<List<PublishedRecord>>,
    private val index: Int,
) : Future<PublishedRecord> {
    public override fun cancel(mayInterruptIfRunning: Boolean): Boolean = false
    public override fun isCancelled(): Boolean = false
    public override fun isDone(): Boolean = result.isDone

    @Throws(ExecutionException::class, InterruptedException::class)
    public override fun get(): PublishedRecord = result.get()[index]

    @Throws(ExecutionException::class, InterruptedException::class, TimeoutException::class)
    public override fun get(timeout: Long, unit: TimeUnit): PublishedRecord = result.get(timeout, unit)[index]

    /** Each observer gets an independent stage. Even a blocking inline continuation cannot hold up another observer. */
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
