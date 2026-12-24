package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.lang.ref.WeakReference
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.IdentityHashMap
import java.util.concurrent.ThreadLocalRandom
import java.util.concurrent.TimeoutException
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.concurrent.withLock

// Registration and retirement share one short critical section. JDBC,
// logging and joins never run under the registry lock.
internal class CleanupRegistry(
    private val start: (Runnable) -> Thread = { task ->
        Thread.ofVirtual().inheritInheritableThreadLocals(false).name("jpgmq-maintenance").start(task)
    },
) {
    private val lock = ReentrantLock()
    private val workers = IdentityHashMap<DataSource, Worker>()

    internal fun current(source: DataSource): Worker? = lock.withLock { workers[source] }

    internal inner class Handle internal constructor(private val worker: Worker) {
        private var last = false
        private var closed = false

        fun stop(): Unit = lock.withLock {
            if (closed) return
            closed = true
            worker.clients.removeIf { it.refersTo(this) || it.refersTo(null) }
            last = worker.clients.isEmpty()
            if (last && worker.borrowing) worker.thread.interrupt()
            if (last || worker.explicit != null) worker.changed.signalAll()
        }

        fun await(deadline: Long) {
            lock.withLock {
                if (!last) return
                // A new first handle can take over this very worker.
                while (workers[worker.source] === worker) {
                    if (worker.clients.isNotEmpty()) return
                    val left = deadline - System.nanoTime()
                    if (left <= 0) timeout()
                    worker.changed.awaitNanos(left)
                }
            }
            if (!worker.thread.join(Duration.ofNanos(maxOf(0, deadline - System.nanoTime())))) timeout()
        }

        private fun timeout(): Nothing = throw TimeoutException("Cleanup still closing. Call close again to wait.")
    }

    fun register(source: DataSource, config: MaintenanceConfig? = null, telemetry: Telemetry? = null): Handle = lock.withLock {
        val worker = workers[source] ?: Worker(source).also {
            it.thread = detached { start(it) }
            workers[source] = it
        }
        val handle = Handle(worker)
        worker.clients.add(Client(handle, config, telemetry))
        if (config != null || worker.clients.size == 1) worker.changed.signalAll()
        handle
    }

    internal class Client(handle: Handle, val config: MaintenanceConfig?, val telemetry: Telemetry?) : WeakReference<Handle>(handle)

    internal inner class Worker(val source: DataSource) : Runnable {
        lateinit var thread: Thread
        val changed = lock.newCondition()
        val clients = mutableListOf<Client>()
        var explicit: Client? = null

        private val plan = CleanupSchedule()
        var borrowing = false
            private set

        // Serialize both edges of checkout with the last stop. Never
        // interrupt a statement or a pool return, even on a late success.
        private val pool = object : DataSource by source {
            override fun getConnection(): Connection {
                lock.withLock {
                    if (clients.isEmpty()) throw Retired()
                    borrowing = true
                }
                val loan = try {
                    source.connection
                } catch (error: Exception) {
                    if (finishCheckout()) throw Retired()
                    throw error
                }
                if (finishCheckout()) {
                    loan.closeBorrowed()
                    throw Retired()
                }
                return loan
            }

            private fun finishCheckout() = lock.withLock {
                borrowing = false
                Thread.interrupted() || clients.isEmpty()
            }
        }

        override fun run() {
            try { runPasses() } catch (error: Throwable) {
                // A fatal worker failure must not strand close or future registrations.
                lock.withLock { retire() }
                throw error
            }
        }

        private fun retire() {
            workers.remove(source)
            changed.signalAll()
        }

        private fun runPasses() {
            var next = System.nanoTime() + plan.startDelay()
            while (true) {
                val (config, telemetry) = lock.withLock {
                    while (true) {
                        clients.removeIf { it.refersTo(null) }
                        if (clients.isEmpty()) return retire()
                        val owner = clients.firstOrNull { it.config != null }
                        if (explicit !== owner) {
                            explicit = owner
                            next = System.nanoTime() + if (owner == null) plan.startDelay() else 0
                        }
                        val left = next - System.nanoTime()
                        if (left <= 0) break
                        // Also collect abandoned handles during a long rights backoff.
                        try { changed.awaitNanos(minOf(left, Duration.ofSeconds(5).toNanos())) }
                        catch (_: InterruptedException) {
                            // An interrupted driver must not strand the identity in
                            // the registry. Only client retirement stops this loop.
                        }
                    }
                    // The handles can have different instances. The Maintenance in
                    // charge decides, then the oldest open handle that has one.
                    explicit?.config to (explicit?.telemetry ?: clients.firstNotNullOfOrNull { it.telemetry })
                }
                val delay = plan.run(pool, config, telemetry)
                next = System.nanoTime() + delay
            }
        }
    }
}

private class Retired : Exception()

internal val cleanup = CleanupRegistry()

internal fun automaticCleanup(
    source: DataSource,
    registry: CleanupRegistry = cleanup,
    telemetry: Telemetry? = null,
): CleanupRegistry.Handle? =
    try { registry.register(source, telemetry = telemetry) } catch (error: Exception) {
        runCatching { LoggerFactory.getLogger(Maintenance::class.java).warn("Automatic cleanup could not start. Check worker capacity or run Maintenance. {}", error.diagnostic()) }
        null
    }

// Only transport and permission backoff are local. The database owns the pace.
internal class CleanupSchedule(
    private val goalMillis: Int = 250,
    private val timeout: Duration = Duration.ofSeconds(2),
    private val clock: () -> Long = System::nanoTime,
    private val pass: (DataSource, Long, Duration, Int, Boolean, Set<Long>) -> CleanupPass = ::cleanupPass,
    private val warn: (String) -> Unit = { LoggerFactory.getLogger(Maintenance::class.java).warn(it) },
) {
    private var after = 0L
    private var ticket: Long? = null
    private val refused = mutableMapOf<Long, Long>()
    private var denied = false
    private var retryAt = clock()
    private var unavailable = false

    fun startDelay(): Long = jitter(1000, 5000)

    fun run(source: DataSource, config: MaintenanceConfig?, telemetry: Telemetry? = null): Long {
        val started = clock()
        if (denied && retryAt - started > 0) return retryAt - started
        val limit = config?.requestTimeout ?: timeout
        val idle = config?.interval?.toNanos() ?: jitter(4000, 6000)
        val begun = System.nanoTime()
        try {
            refused.values.removeIf { started - it >= 0 }
            val step = pass(source, after, limit, config?.passTarget?.toMillis()?.toInt() ?: goalMillis,
                config == null, refused.keys)
            telemetry?.cleaned(step, System.nanoTime() - begun)
            if (step.report) report(source, limit, telemetry)
            if (step.denied) return missingRights()
            denied = false
            unavailable = false
            val delay = (step.restMillis * 1_000_000).toLong()
            if (step.id == null) {
                // Only the owner of the most recent automatic pass follows
                // early wakes, including repeated backwards clock steps.
                if (ticket == step.ticket && delay > 0) return minOf(idle, delay)
                ticket = null
                return idle
            }
            ticket = if (config == null) step.ticket else null
            after = step.id
            if (step.failure?.startsWith("42501") == true) {
                refused[after] = clock() + jitter(240000, 360000)
            }
            return delay
        } catch (error: Exception) {
            if (error is Retired) return idle
            telemetry?.cleanupFailed(error, System.nanoTime() - begun)
            if (error is SQLException && error.sqlState == "42501") return missingRights()
            if (!unavailable) warning("Cleanup unavailable. Check database and pool access. Will retry. ${error.diagnostic()}")
            unavailable = true
            return idle
        }
    }

    // The election and work are already committed. A failure on this
    // separate loan must not change scheduling or trigger permission backoff.
    private fun report(source: DataSource, limit: Duration, telemetry: Telemetry?) {
        val begun = System.nanoTime()
        try {
            val overdue = cleanupReport(source, limit)
            telemetry?.reported(overdue.size, null, System.nanoTime() - begun)
            overdue.forEach(::warning)
        } catch (_: Retired) {
            // The last client closed between loans.
        } catch (error: Exception) {
            telemetry?.reported(null, error, System.nanoTime() - begun)
            warning("Cannot inspect jpgmq.cleanup. Check read grants and connectivity. ${error.diagnostic()}")
        }
    }

    private fun missingRights(): Long {
        if (!denied) warning("Cleanup permission denied. Grant cleanup rights or set automaticCleanup=false and run Maintenance with a privileged pool.")
        denied = true
        val delay = jitter(240000, 360000)
        retryAt = clock() + delay
        return delay
    }

    private fun warning(message: String) {
        runCatching { warn(message) }
    }

    private fun jitter(min: Long, max: Long) = ThreadLocalRandom.current().nextLong(min, max) * 1_000_000
}
