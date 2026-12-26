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
): CleanupPass = TimedSource(source, requestTimeout).borrow { c ->
    c.prepareStatement("CALL jpgmq.maintain(?, ?, ?, NULL)").use { s ->
        s.setLong(1, after)
        s.setInt(2, goalMillis)
        s.setBoolean(3, automatic)
        s.executeQuery().use { r -> check(r.next()); decodePass(r.getString(1)) }
    }
}

// The procedure returns an extensible object of scalar fields. A report is an array of strings.
internal fun decodePass(text: String): CleanupPass {
    val fields = mutableMapOf<String, String>()
    JsonCursor(text).read('{', '}') {
        val name = string()
        space()
        expect(':')
        space()
        if (text[i] == '"') fields[name] = string()
        else {
            val start = i
            while (text[i] != ',' && text[i] != '}') i++
            val value = text.substring(start, i).trim()
            if (value != "null") fields[name] = value
        }
    }
    return CleanupPass(fields["id"]?.toLong(), fields["waiting"]?.toDouble(), fields["failure"],
        fields["rest"]?.toDouble() ?: 0.0, fields["report"].toBoolean(), fields["ticket"]?.toLong() ?: 0, fields["done"])
}

private fun JsonCursor.space() { while (text.getOrNull(i)?.isWhitespace() == true) i++ }

private inline fun JsonCursor.read(open: Char, close: Char, entry: JsonCursor.() -> Unit) {
    expect(open)
    space()
    if (text[i] != close) while (true) {
        entry()
        space()
        if (text[i] == close) break
        expect(',')
        space()
    }
    expect(close)
    check(i == text.length)
}

internal fun cleanupReport(source: DataSource, timeout: Duration): List<String> =
    TimedSource(source, timeout).borrow { c ->
        c.prepareStatement("CALL jpgmq.cleanup_report(NULL)").use { s ->
            s.executeQuery().use { r ->
                check(r.next())
                buildList { JsonCursor(r.getString(1)).read('[', ']') { add(string()) } }
            }
        }
    }
