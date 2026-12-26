package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import java.time.Duration

/**
 * Explicit cleanup settings for the shared worker.
 * The block runs on this thread. Invalid settings throw [IllegalArgumentException].
 */
public class MaintenanceConfig private constructor(options: Options) {
    public constructor() : this(Options())
    public constructor(configure: Configure<Options> = Configure {}) :
        this(configure.options(Options()))

    /** Mutable defaults for the configuration block. Later changes do not affect the handle. */
    public class Options internal constructor() {
        /** Idle delay between explicit cleanup checks, positive and at most a day. */
        public var interval: Duration = Duration.ofSeconds(5)
        /** Time goal per cleanup pass. Null selects a quarter of requestTimeout rounded down to at least 1 ms. */
        public var passTarget: Duration? = null
        /** Request cancellation per library statement after this many whole milliseconds. Excludes pool checkout. */
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        /** Instance for this handle. Null selects the global instance at construction. */
        public var openTelemetry: OpenTelemetry? = null
    }

    internal val interval = options.interval
    internal val requestTimeout = options.requestTimeout
    internal val passTarget = options.passTarget ?: Duration.ofMillis(maxOf(1, requestTimeout.requestMillis() / 4).toLong())
    internal val openTelemetry = options.openTelemetry

    init {
        require(passTarget.requestMillis() <= requestTimeout.requestMillis()) { "passTarget exceeds requestTimeout." }
        require(interval > Duration.ZERO && interval <= Duration.ofDays(1)) { "Use a positive interval up to one day." }
    }
}
