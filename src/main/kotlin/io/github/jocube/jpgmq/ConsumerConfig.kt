package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import java.time.Duration

/** First start only. LATEST starts at the head, EARLIEST at the retention floor. Neither skips a later expiry. */
public enum class AutoOffsetReset { LATEST, EARLIEST }

/**
 * Reader settings for one group. Group names follow topic naming rules.
 * The block runs on this thread. Invalid settings throw [IllegalArgumentException].
 */
public class ConsumerConfig private constructor(internal val groupId: String, options: Options) {
    @JvmOverloads
    public constructor(groupId: String, configure: Configure<Options> = Configure {}) :
        this(groupId, configure.options(Options()))

    /** Mutable defaults for the configuration block. Later changes do not affect the handle. */
    public class Options internal constructor() {
        /** Participate in the automatic cleaner shared by this pool. */
        public var automaticCleanup: Boolean = true
        /** Request cancellation per library statement after this many whole milliseconds. Heartbeats can cancel earlier. Excludes pool checkout. */
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        /** Where to start a partition without a saved position. */
        public var autoOffsetReset: AutoOffsetReset = AutoOffsetReset.LATEST
        /** Maximum records per poll, from 1 to 8192. */
        public var maxPollRecords: Int = 500
        /** Lease duration without renewal before takeover. */
        public var sessionTimeout: Duration = Duration.ofSeconds(45)
        /** Longest pause between polls before another member can take over. */
        public var maxPollInterval: Duration = Duration.ofMinutes(5)
        /** Soft byte budget across the subscription. One last row can cross it. */
        public var fetchMaxBytes: Int = MIB
        /** Maximum backoff between empty reads, also capped at one third of the poll interval. */
        public var fetchMaxWait: Duration = Duration.ofMillis(500)
        /** Instance for this handle. Null selects the global instance at construction. */
        public var openTelemetry: OpenTelemetry? = null
    }

    internal val heartbeatInterval: Long get() = minOf(sessionTimeout, maxPollInterval).toNanos() / 3

    internal val automaticCleanup = options.automaticCleanup
    internal val requestTimeout = options.requestTimeout
    internal val autoOffsetReset = options.autoOffsetReset
    internal val maxPollRecords = options.maxPollRecords
    internal val sessionTimeout = options.sessionTimeout
    internal val maxPollInterval = options.maxPollInterval
    internal val fetchMaxBytes = options.fetchMaxBytes
    internal val fetchMaxWait = options.fetchMaxWait
    internal val openTelemetry = options.openTelemetry

    init {
        requestTimeout.requestMillis()
        require(fetchMaxBytes > 0) { "fetchMaxBytes must be positive." }
        checkName(groupId, "Group ID")
        require(maxPollRecords in 1..MAX_RECORDS) { "maxPollRecords must be between 1 and $MAX_RECORDS." }
        for (timeout in listOf(sessionTimeout, maxPollInterval, fetchMaxWait)) {
            require(timeout > Duration.ZERO && timeout <= Duration.ofDays(1) && timeout.nano % 1_000_000 == 0) {
                "Use positive whole milliseconds up to one day."
            }
        }
    }
}
