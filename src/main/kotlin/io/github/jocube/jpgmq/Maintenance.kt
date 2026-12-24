package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import java.time.Duration
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

/**
 * Explicit cleanup settings for the shared worker.
 * The block runs on this thread. Invalid settings throw [IllegalArgumentException].
 */
public class MaintenanceConfig @JvmOverloads constructor(configure: Configure<Options> = Configure {}) {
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

    /** Effective [Options.interval]. */
    public val interval: Duration
    /** Effective [Options.passTarget] after choosing the default if omitted. */
    public val passTarget: Duration
    /** Effective [Options.requestTimeout]. */
    public val requestTimeout: Duration
    /** Effective [Options.openTelemetry]. */
    public val openTelemetry: OpenTelemetry?

    init {
        val options = configure.options(Options())
        interval = options.interval
        requestTimeout = options.requestTimeout
        openTelemetry = options.openTelemetry
        passTarget = options.passTarget ?: Duration.ofMillis(maxOf(1, requestTimeout.requestMillis() / 4).toLong())
        require(passTarget.requestMillis() <= requestTimeout.requestMillis()) { "passTarget exceeds requestTimeout." }
        require(interval > Duration.ZERO && interval <= Duration.ofDays(1))
    }
}

/** Join or start the shared virtual cleanup thread for this pool. The caller retains ownership of the pool. */
public class Maintenance @JvmOverloads constructor(
    dataSource: DataSource,
    config: MaintenanceConfig = MaintenanceConfig(),
) : AutoCloseable {
    private val telemetry = Telemetry.open(config.openTelemetry)
    private val handle = cleanup.register(dataSource, config, telemetry)

    /** Stop with the default 30-second wait. */
    @Throws(TimeoutException::class, InterruptedException::class)
    override fun close(): Unit = close(Duration.ofSeconds(30))

    /** Leave cleanup. The last handle waits for the worker. Retry close after [TimeoutException] or [InterruptedException]. */
    @Throws(TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        require(!timeout.isNegative)
        val deadline = System.nanoTime() + timeout.toNanos()
        handle.stop()
        telemetry?.close()
        handle.await(deadline)
    }
}

internal fun maintain(
    source: DataSource,
    after: Long = 0,
    requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT,
): Long? = cleanupPass(source, after, requestTimeout, maxOf(1, requestTimeout.requestMillis() / 4)).id

internal class CleanupPass(
    val id: Long?,
    val waiting: Double?,
    val failure: String?,
    val restMillis: Double,
    val denied: Boolean,
    val report: Boolean,
    val ticket: Long,
    val done: String? = null,
)

internal fun cleanupPass(
    source: DataSource,
    after: Long,
    requestTimeout: Duration,
    goalMillis: Int,
    automatic: Boolean = false,
    refused: Set<Long> = emptySet(),
): CleanupPass = TimedSource(source, requestTimeout).borrow { c ->
    c.prepareStatement("CALL jpgmq.maintain(?, ?, ?, ?::bigint[], NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)").use { s ->
        s.setLong(1, after)
        s.setInt(2, goalMillis)
        s.setBoolean(3, automatic)
        s.setString(4, refused.joinToString(prefix = "{", postfix = "}"))
        s.executeQuery().use { r ->
            check(r.next())
            CleanupPass(
                r.getLong(1).takeUnless { r.wasNull() },
                r.getDouble(2).takeUnless { r.wasNull() },
                r.getString(3), r.getDouble(4), r.getBoolean(5), r.getBoolean(6), r.getLong(7),
                r.getString(8),
            )
        }
    }
}

internal fun cleanupReport(source: DataSource, timeout: Duration): List<String> =
    TimedSource(source, timeout).borrow { c ->
        c.prepareStatement("CALL jpgmq.cleanup_report(NULL)").use { s ->
            s.executeQuery().use { r ->
                check(r.next())
                (r.getArray(1)?.array as? Array<*>)?.map { it.toString() }.orEmpty()
            }
        }
    }
