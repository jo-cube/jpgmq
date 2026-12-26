package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import java.time.Duration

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
