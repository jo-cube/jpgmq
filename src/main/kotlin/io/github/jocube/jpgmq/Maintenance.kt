package io.github.jocube.jpgmq

import java.time.Duration
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

public class MaintenanceConfig @JvmOverloads constructor(configure: Configure<Options> = Configure {}) {
    public class Options internal constructor() {
        public var interval: Duration = Duration.ofSeconds(5)
        public var passTarget: Duration? = null
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
    }

    public val interval: Duration
    public val passTarget: Duration
    public val requestTimeout: Duration

    init {
        val options = configure.options(Options())
        interval = options.interval
        requestTimeout = options.requestTimeout
        passTarget = options.passTarget ?: Duration.ofMillis(maxOf(1, requestTimeout.requestMillis() / 4).toLong())
        require(passTarget.requestMillis() <= requestTimeout.requestMillis()) { "passTarget exceeds requestTimeout." }
        require(interval > Duration.ZERO && interval <= Duration.ofDays(1))
    }
}

/** Starts a cleanup worker. The caller retains ownership of the pool. */
public class Maintenance @JvmOverloads constructor(
    dataSource: DataSource,
    config: MaintenanceConfig = MaintenanceConfig(),
) : AutoCloseable {
    private val handle = cleanup.register(dataSource, config)

    @Throws(TimeoutException::class, InterruptedException::class)
    override fun close(): Unit = close(Duration.ofSeconds(30))

    @Throws(TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        require(!timeout.isNegative)
        val deadline = System.nanoTime() + timeout.toNanos()
        handle.stop()
        handle.await(deadline)
    }
}

internal fun maintain(
    source: DataSource,
    after: Long = 0,
    requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT,
): Long? = cleanupPass(source, after, requestTimeout, maxOf(1, requestTimeout.requestMillis() / 4))?.id

internal class CleanupPass(val id: Long, val waiting: Double?, val failure: String?)

internal fun cleanupPass(
    source: DataSource,
    after: Long,
    requestTimeout: Duration,
    goalMillis: Int,
): CleanupPass? = TimedSource(source, requestTimeout).borrow { c ->
    c.prepareStatement("SELECT * FROM jpgmq.maintain(?, ?)").use { s ->
        s.setLong(1, after)
        s.setInt(2, goalMillis)
        s.executeQuery().use { r ->
            check(r.next())
            val id = r.getLong(1)
            if (r.wasNull()) null else CleanupPass(id, r.getDouble(2).takeUnless { r.wasNull() }, r.getString(3))
        }
    }
}
