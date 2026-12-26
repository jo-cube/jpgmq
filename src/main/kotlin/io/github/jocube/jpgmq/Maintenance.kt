package io.github.jocube.jpgmq

import java.time.Duration
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

/** Join or start the shared virtual cleanup thread for this pool. The caller retains ownership of the pool. */
public class Maintenance @JvmOverloads constructor(
    dataSource: DataSource,
    config: MaintenanceConfig = MaintenanceConfig(),
) : AutoCloseable {
    private val telemetry = Telemetry.open(config.openTelemetry)
    private val handle = cleanup.register(dataSource, config, telemetry)

    /** Stop with the default 30-second wait. Interruption restores the flag
     * and throws [TimeoutException]. Clear the interrupt before calling close again. */
    @Throws(TimeoutException::class)
    override fun close(): Unit = closeWithDefaultTimeout(::close)

    /** Leave cleanup. The last handle waits for the worker. Retry close after [TimeoutException] or [InterruptedException]. */
    @Throws(TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        require(!timeout.isNegative) { "Use a nonnegative close timeout." }
        val deadline = System.nanoTime() + NANOSECONDS.convert(timeout)
        handle.stop()
        telemetry?.close()
        handle.await(deadline)
    }
}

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
            check(r.next()) { "Missing cleanup result. Check the installed schema." }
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
                check(r.next()) { "Missing cleanup result. Check the installed schema." }
                (r.getArray(1)?.array as? Array<*>)?.map { it.toString() }.orEmpty()
            }
        }
    }
