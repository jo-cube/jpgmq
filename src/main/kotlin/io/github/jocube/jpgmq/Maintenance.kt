package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

public class MaintenanceConfig @JvmOverloads constructor(configure: Configure<Options> = Configure {}) {
    public class Options internal constructor() {
        public var interval: Duration = Duration.ofSeconds(5)
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
    }

    public val interval: Duration
    public val requestTimeout: Duration

    init {
        val options = configure.options(Options())
        interval = options.interval
        requestTimeout = options.requestTimeout
        requestTimeout.requestMillis()
        require(interval > Duration.ZERO && interval <= Duration.ofDays(1))
    }
}

/** Starts a cleanup worker. The caller retains ownership of the pool. */
public class Maintenance @JvmOverloads constructor(
    private val dataSource: DataSource,
    private val config: MaintenanceConfig = MaintenanceConfig(),
) : AutoCloseable {
    private val stop = CountDownLatch(1)
    private val worker: Thread

    init {
        worker = Thread.ofVirtual().name("jpgmq-maintenance").start(::run)
    }

    private fun run() {
        var after = 0L
        while (stop.count > 0) {
            try {
                val id = maintain(dataSource, after, config.requestTimeout)
                if (id != null) {
                    after = id
                    continue
                }
            } catch (error: Exception) {
                LoggerFactory.getLogger(Maintenance::class.java).warn("Could not run cleanup. Will retry.", error)
            }
            stop.await(config.interval.toNanos(), NANOSECONDS)
        }
    }

    @Throws(TimeoutException::class, InterruptedException::class)
    override fun close(): Unit = close(Duration.ofSeconds(30))

    @Throws(TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        require(!timeout.isNegative)
        stop.countDown()
        if (!worker.join(timeout)) throw TimeoutException("Maintenance still closing. Call close again to wait.")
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
