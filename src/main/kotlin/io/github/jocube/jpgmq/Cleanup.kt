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

    fun register(source: DataSource, config: MaintenanceConfig? = null): Handle = lock.withLock {
        val worker = workers[source] ?: Worker(source).also {
            it.thread = start(it)
            workers[source] = it
        }
        val handle = Handle(worker)
        worker.clients.add(Client(handle, config))
        if (config != null || worker.clients.size == 1) worker.changed.signalAll()
        handle
    }

    internal class Client(handle: Handle, val config: MaintenanceConfig?) : WeakReference<Handle>(handle)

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
            var next = System.nanoTime() + plan.startDelay()
            while (true) {
                val config = lock.withLock {
                    while (true) {
                        clients.removeIf { it.refersTo(null) }
                        if (clients.isEmpty()) {
                            workers.remove(source)
                            changed.signalAll()
                            return
                        }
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
                    explicit?.config
                }
                val delay = plan.run(pool, config)
                next = System.nanoTime() + delay
            }
        }
    }
}

private class Retired : Exception()

internal val cleanup = CleanupRegistry()

internal fun automaticCleanup(source: DataSource, registry: CleanupRegistry = cleanup): CleanupRegistry.Handle? =
    try { registry.register(source) } catch (error: Exception) {
        runCatching { LoggerFactory.getLogger(Maintenance::class.java).warn("Could not start automatic cleanup.", error) }
        null
    }

// Per-worker feedback. The server still owns row budgets, retry times
// and every decision about which offsets it is safe to clean.
internal class CleanupSchedule(
    private val goalMillis: Int = 250,
    private val rest: Int = 10,
    private val timeout: Duration = Duration.ofSeconds(2),
    private val clock: () -> Long = System::nanoTime,
    private val pass: (DataSource, Long, Duration, Int) -> CleanupPass? = ::cleanupPass,
    private val warn: (String) -> Unit = { LoggerFactory.getLogger(Maintenance::class.java).warn(it) },
) {
    private var after = 0L
    private val backlog = mutableMapOf<Long, Double>()
    private var denied = false
    private var reportAt = clock() + REPORT
    private var retryAt = clock()
    private var unavailable = false
    private val warned = mutableSetOf<Long>()
    private var multiplier = rest

    fun startDelay(): Long = jitter(1000, 5000)

    fun run(source: DataSource, config: MaintenanceConfig?): Long {
        val started = clock()
        if (denied && retryAt - started > 0) return retryAt - started
        val limit = config?.requestTimeout ?: timeout
        val idle = config?.interval?.toNanos() ?: jitter(4000, 6000)
        try {
            if (started - reportAt >= 0 && !denied) {
                reportAt = started + REPORT
                warned.clear()
                try { report(source, limit) } catch (_: Retired) { return idle } catch (error: Exception) {
                    // Inspection grants are independent of the right to clean.
                    warning("Cannot inspect jpgmq.cleanup. Check SELECT permission and connectivity. ${error.message}")
                }
                return restAfter(started)
            }
            val step = pass(source, after, limit, config?.passTarget?.toMillis()?.toInt() ?: goalMillis)
            if (step != null) {
                after = step.id
                if (step.failure?.startsWith("42501") == true) return missingRights()
                if (step.failure != null && warned.add(step.id)) {
                    warning("Cleanup failed for topic ${step.id}. Check jpgmq.cleanup. ${step.failure}")
                }
                step.waiting?.let { pending ->
                    val previous = backlog.put(step.id, pending)
                    multiplier = if (previous != null && pending > previous) maxOf(1, multiplier / 2) else rest
                }
            }
            denied = false
            unavailable = false
            if (step == null) return idle
            return if (config == null) restAfter(started) else 0
        } catch (error: Exception) {
            if (error is Retired) return idle
            if (error is SQLException && error.sqlState == "42501") return missingRights()
            if (!unavailable) warning("Cleanup unavailable. Will retry. ${error.message}")
            unavailable = true
            return idle
        }
    }

    private fun missingRights(): Long {
        if (!denied) warning("Cleanup permission denied. Grant cleanup rights or set automaticCleanup=false and run Maintenance with a privileged pool.")
        denied = true
        val delay = jitter(240000, 360000)
        retryAt = clock() + delay
        return delay
    }

    private fun restAfter(start: Long) = maxOf(1_000_000L, (clock() - start) * multiplier)

    private fun warning(message: String) {
        runCatching { warn(message) }
    }

    private fun report(source: DataSource, limit: Duration) {
        TimedSource(source, limit).borrow { c ->
            c.prepareStatement("""
                SELECT topic, work, overdue_since, status, pending, blocked_on, last_error
                FROM jpgmq.cleanup WHERE overdue_since<=statement_timestamp()-interval '5 minutes'
                   OR last_error IS NOT NULL
            """).use { s ->
                s.executeQuery().use { rows ->
                    while (rows.next()) warning("Cleanup for ${rows.getString(1)} needs ${rows.getString(2)} " +
                        "since ${rows.getString(3)} (${rows.getString(4)}), pending=${rows.getString(5)}, " +
                        "blocker=${rows.getString(6)}, error=${rows.getString(7)}")
                }
            }
        }
    }

    private fun jitter(min: Long, max: Long) = ThreadLocalRandom.current().nextLong(min, max) * 1_000_000

    private companion object {
        val REPORT = Duration.ofMinutes(5).toNanos()
    }
}
