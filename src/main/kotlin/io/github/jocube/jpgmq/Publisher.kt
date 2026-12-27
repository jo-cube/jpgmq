package io.github.jocube.jpgmq

import org.postgresql.util.PSQLWarning
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.SQLTimeoutException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.Condition
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.concurrent.withLock

private fun failed(cause: Throwable) = PublicationException(WriteOutcome.NOT_COMMITTED, cause)

internal fun executionFailure(cause: SQLException): PublicationException {
    // Only a positive rejection proves rollback after auto-commit execution starts.
    val state = cause.sqlState
    val rejected = when (state?.take(2)) {
        "0A", "21", "22", "23", "42", "53", "54", "55", "P0" -> true
        "25" -> state != "25P04" // transaction timeout terminates the session
        "40" -> state != "40003" // statement completion unknown
        "57" -> state == "57014" // query cancelled, never infer rollback from server termination
        else -> false
    }
    val outcome = if (rejected) WriteOutcome.NOT_COMMITTED else WriteOutcome.UNKNOWN
    return PublicationException(outcome, cause)
}

internal class Work {
    val result = CompletableFuture<List<PublishedRecord>>()
    private var dispatched = false

    fun execute(statement: PreparedStatement, topic: Topic): ResultSet {
        synchronized(this) {
            check(!result.isDone) { "Publisher closed before execution." }
            dispatched = true
        }
        // Only execution can report a server rejection. Decoding and release
        // can also fail with SQL states such as 22003 after a successful write.
        val rows = try { statement.executeQuery() } catch (error: SQLException) {
            if (error is SQLTimeoutException && error.sqlState == "57014") {
                throw executionFailure(SQLException("${error.message} Another transaction may hold a partition in topic " +
                    "${topic.config.name}, or the server may be slow.", error.sqlState, error))
            }
            throw executionFailure(error)
        }
        // PostgreSQL can cancel just the synchronous replication wait after
        // local commit. Never classify a warning or a failure reading it as rollback.
        var warning = statement.warnings
        while (warning != null) {
            if (warning.sqlState == "01000") {
                val server = (warning as? PSQLWarning)?.serverErrorMessage
                val reason = when {
                    server == null -> "Cannot verify standby confirmation through this JDBC wrapper."
                    server.file == "syncrep.c" && server.routine == "SyncRepWaitForLSN" ->
                        "Stored on the primary but not confirmed by the synchronous standby."
                    else -> null
                }
                if (reason != null) throw SQLException(reason, warning.sqlState, warning)
            }
            warning = warning.nextWarning
        }
        return rows
    }

    fun failure(): Throwable? = if (result.isCompletedExceptionally) result.exceptionNow() else null

    @Synchronized fun reject(error: Throwable) {
        if (result.isDone) return
        result.completeExceptionally(when {
            !dispatched -> failed(error)
            error is PublicationException -> error
            else -> PublicationException(WriteOutcome.UNKNOWN, error)
        })
    }
}

/**
 * Thread-safe publisher. The caller owns the pool and its checkout limit. Bound concurrent immediate calls separately.
 * Publication errors carry a [WriteOutcome]. Waiting threads can receive [PublishInterruptedException].
 */
public class Publisher @JvmOverloads constructor(
    dataSource: DataSource,
    private val config: PublisherConfig = PublisherConfig(),
) : AutoCloseable {
    private val telemetry = Telemetry.open(config.openTelemetry)
    private val maintenance = if (config.automaticCleanup) automaticCleanup(dataSource, telemetry = telemetry) else null
    private val dataSource = TimedSource(dataSource, config.requestTimeout)
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val immediate = mutableSetOf<Immediate>()
    private val groups = mutableMapOf<TopicPartition, Group>()

    private var callers = 0
    private var closing = false
    private val next = AtomicInteger()
    private val warned = AtomicBoolean()
    private val logger = LoggerFactory.getLogger(Publisher::class.java)

    private fun warn() {
        if (warned.compareAndSet(false, true)) runCatching {
            logger.warn("synchronous_commit is off. Enable it to protect confirmed messages on crash.")
        }
    }

    private fun prepare(records: List<PublishRecord>): ArrayList<Message> = try {
        require(records.size <= MAX_RECORDS) { "Publish at most $MAX_RECORDS records in one call." }
        var bytes = 0
        records.mapTo(ArrayList(records.size)) {
            require(it.topic == records.first().topic) { "Publish one topic per call." }
            Message(it).also { message ->
                bytes += message.bytes
                require(bytes <= MAX_CALL_BYTES) { "Call exceeds 16 MiB." }
            }
        }
    } catch (error: IllegalArgumentException) {
        throw failed(error)
    }

    /** Wait for one auto-commit write on a virtual thread. Throws [PublicationException] on rejection or uncertain storage. */
    @Throws(PublicationException::class, PublishInterruptedException::class)
    public fun publish(record: PublishRecord): PublishedRecord = publish(listOf(record), single = true).single()

    /** Wait for one atomic, single-topic write on a virtual thread. Returns input order or throws [PublicationException]. */
    @Throws(PublicationException::class, PublishInterruptedException::class)
    public fun publish(records: List<PublishRecord>): List<PublishedRecord> = publish(records, single = false)

    private fun publish(records: List<PublishRecord>, single: Boolean): List<PublishedRecord> {
        val operation = telemetry?.publishing(Call.PUBLISH, records, single, config.traceHeaders)
        val stored = try {
            val messages = prepare(records)
            operation?.trace(records, messages)
            if (messages.isEmpty()) {
                lock.withLock { ensureOpen() }
                emptyList()
            } else {
                val call = Immediate(messages, next, operation)
                val receipt = lock.withLock {
                    ensureOpen()
                    if (Thread.interrupted()) throw PublishInterruptedException(null)
                    admit(call)
                }
                receipt.await(operation)
            }
        } catch (error: Throwable) {
            if (error !is PublishInterruptedException || error.pending == null) operation?.finish(error)
            throw error
        }
        operation?.finish(null)
        return stored
    }

    // Reserve in admission order, before starting the workers. Only the tail
    // can grow, even while it waits for a place or a connection.
    private inner class Group {
        var open: Immediate? = null
        private var active = 0
        private val waiting = linkedMapOf<Immediate, Condition>()

        fun register(batch: Immediate) {
            open = batch.takeIf { it.shareable }
            if (active < config.maxInFlightPerPartition && waiting.isEmpty()) active++
            else waiting[batch] = lock.newCondition()
        }

        fun enter(batch: Immediate, deadline: Long): Boolean = lock.withLock {
            val turn = waiting[batch] ?: return !batch.work.result.isDone
            while (!batch.work.result.isDone) {
                val left = deadline - System.nanoTime()
                if (left <= 0) throw TimeoutException("Partition busy for ${config.requestTimeout}.")
                if (active < config.maxInFlightPerPartition && waiting.keys.first() === batch) {
                    waiting.remove(batch)
                    active++
                    wakeNext()
                    return true
                }
                turn.awaitNanos(left)
            }
            false
        }

        private fun wakeNext() {
            if (active < config.maxInFlightPerPartition) waiting.values.firstOrNull()?.signal()
        }

        fun leave(batch: Immediate) {
            if (open === batch) open = null
            if (waiting.remove(batch) == null) active--
            if (active == 0 && waiting.isEmpty()) groups.remove(batch.partition)
            else wakeNext()
        }

        fun wakeAll() = waiting.values.forEach { it.signal() }
    }

    private fun admit(call: Immediate): Receipt {
        val group = call.partition?.let { groups.getOrPut(it) { Group() } }
        val tail = group?.open
        if (tail != null && call.shareable && !tail.work.result.isDone && tail.accepts(call.messages.size, call.bytes)) {
            return tail.join(call)
        }
        val receipt = Receipt(call.work, 0, call.messages.size)
        immediate.add(call)
        group?.register(call)
        val deadline = System.nanoTime() + config.requestTimeout.toNanos()
        try {
            Thread.ofVirtual().inheritInheritableThreadLocals(false).name("jpgmq-publish").start {
                try {
                    if (group == null || group.enter(call, deadline)) execute(call, call.operation, group)
                } catch (error: Throwable) {
                    call.work.reject(error)
                } finally {
                    lock.withLock { finished(call, group) }
                }
            }
        } catch (error: Throwable) {
            finished(call, group)
            call.work.reject(error)
        }
        return receipt
    }

    private fun finished(batch: Immediate, group: Group?) {
        immediate.remove(batch)
        group?.leave(batch)
        if (closing && immediate.isEmpty()) changed.signalAll()
    }

    /**
     * Write one topic on this thread in the supplied transaction with auto-commit disabled.
     * Roll back on [PublicationException]. Offsets are provisional until you commit. Your connection limits apply.
     */
    @Throws(PublicationException::class)
    public fun publish(connection: Connection, records: List<PublishRecord>): List<PublishedRecord> {
        val operation = telemetry?.publishing(Call.PUBLISH_IN_TRANSACTION, records, single = false, config.traceHeaders)
        val stored = try { operation?.context.during { append(connection, records, operation) } } catch (error: Throwable) {
            operation?.finish(error)
            throw error
        }
        operation?.finish(null)
        return stored
    }

    private fun append(connection: Connection, records: List<PublishRecord>, operation: Telemetry.Publication?): List<PublishedRecord> {
        val messages = prepare(records)
        operation?.trace(records, messages)
        lock.withLock { ensureOpen(); callers++ }
        try {
            require(!connection.autoCommit) { "Caller publishing requires autoCommit=false." }
            if (messages.isEmpty()) return emptyList()
            return Append(messages, messages.routes(next)).execute(connection, PreparedStatement::executeQuery, ::warn)
        } catch (error: Throwable) {
            throw failed(error)
        } finally {
            lock.withLock {
                callers--
                if (closing && callers == 0) changed.signalAll()
            }
        }
    }

    private fun execute(batch: Batch, operation: Telemetry.Publication?, group: Group? = null) {
        val work = batch.work
        try {
            // Admission has handed the caller a result. Even attaching the context can fail.
            operation?.context.during {
                val routes = (batch as? Immediate)?.routes ?: batch.messages.routes(next)
                val prepared = if (group == null) Append(batch.messages, routes) else null
                dataSource.borrow { loan ->
                    val append = prepared ?: run {
                        lock.withLock { if (group?.open === batch) group.open = null }
                        // Only calls routed to this same partition could join during checkout.
                        val size = batch.messages.size
                        Append(batch.messages, if (size == routes.size) routes else IntArray(size) { routes[0] })
                    }
                    work.result.complete(append.execute(loan, { work.execute(it, batch.topic) }, ::warn))
                }
            }
        } catch (error: Throwable) {
            if (work.result.isDone) warning(Publisher::class.java, "Publisher worker failed after completion.", error)
            else work.reject(error)
        }
    }

    private fun ensureOpen() {
        if (closing) throw failed(IllegalStateException("Publisher closed."))
    }

    private fun awaitBuffer(message: Message, trace: TraceHeaders?, cost: Int) {
        var left = config.maxBlock.toNanos()
        ensureOpen()
        while (config.bufferMemory - buffered < message.charge) {
            if (cost > 0 && config.bufferMemory - buffered >= message.charge - cost) {
                message.detach(checkNotNull(trace), cost)
                break
            }
            open.values.forEach(::ready)
            if (left <= 0) throw failed(TimeoutException("Buffer full for ${config.maxBlock}."))
            try {
                left = changed.awaitNanos(left)
            } catch (_: InterruptedException) {
                throw PublishInterruptedException(null)
            }
            ensureOpen()
        }
        if (Thread.interrupted()) throw PublishInterruptedException(null)
    }

    // A ready batch can still grow until the sender takes it or a flush seals it.
    private val open = linkedMapOf<Topic, SendBatch>()
    private val queue = ArrayDeque<SendBatch>()
    private var buffered = 0L
    private val senders = mutableListOf<Thread>()
    private val executing = mutableMapOf<Topic, SendBatch>()

    /**
     * Snapshot a record and wait at most [PublisherConfig.Options.maxBlock] for buffer space. Admission can throw
     * [PublicationException] or [PublishInterruptedException]. A sender stores the batch. Check the receipt.
     */
    @Throws(PublicationException::class, PublishInterruptedException::class)
    public fun send(record: PublishRecord): SendFuture {
        val telemetry = telemetry ?: return admit(record, null)
        val started = System.nanoTime()
        val origin = telemetry.origin(record, config.traceHeaders)
        return try { admit(record, origin) } catch (error: Exception) {
            telemetry.refused(record.topic, started, error)
            throw error
        }
    }

    private fun admit(record: PublishRecord, origin: Origin?): SendFuture {
        val message = try { Message(record) } catch (error: IllegalArgumentException) { throw failed(error) }
        if (message.charge > config.bufferMemory) throw failed(IllegalArgumentException("Message exceeds bufferMemory."))
        val trace = origin?.headers
        val cost = if (trace == null) 0 else message.attach(trace, MAX_CALL_BYTES)
        return lock.withLock {
            awaitBuffer(message, trace, cost)
            if (senders.size < config.maxInFlightRequests && message.topic !in open && message.topic !in executing &&
                senders.size <= executing.size + open.size + queue.size) {
                senders.add(detached {
                    Thread.ofVirtual().inheritInheritableThreadLocals(false).name("jpgmq-send").start(::sendLoop)
                })
            }
            val previous = open[message.topic]
            val batch = if (previous != null && previous.accepts(1, message.charge)) previous else {
                if (previous != null) {
                    ready(previous)
                    open.remove(message.topic) // A replacement starts a new linger interval at the tail.
                }
                SendBatch(message.topic, telemetry?.waiting(message.topic)).also {
                    open[message.topic] = it
                    changed.signalAll()
                }
            }
            buffered += message.charge
            val result = batch.add(message)
            if (origin != null) batch.link(origin.context)
            if (batch.messages.size == MAX_RECORDS || batch.bytes >= MAX_CALL_BYTES) ready(batch)
            else if (batch.bytes >= config.batchSize && batch.readiness == Readiness.GATHERING) {
                ready(batch, Readiness.TARGET)
            }
            result
        }
    }

    private fun ready(batch: SendBatch, state: Readiness = Readiness.READY) {
        if (batch.readiness == Readiness.READY) return
        if (batch.readiness == Readiness.GATHERING) queue.addLast(batch)
        batch.readiness = state
        changed.signalAll()
    }

    private fun sealAll() {
        open.values.forEach(::ready)
        open.clear()
    }

    private fun takeBatch(): SendBatch? {
        lock.withLock {
            while (true) {
                val oldest = open.values.firstOrNull { it.readiness != Readiness.READY }
                val delay = if (oldest == null) 0 else config.linger.toNanos() - (System.nanoTime() - oldest.started)
                if (oldest != null && delay <= 0) {
                    ready(oldest)
                    continue
                }
                // A byte target can wake an idle publisher. Extra workers wait for
                // linger, pressure, a hard limit or flush before splitting a burst.
                val index = queue.indexOfFirst {
                    it.topic !in executing && (executing.isEmpty() || it.readiness == Readiness.READY)
                }
                if (index >= 0) {
                    val batch = queue.removeAt(index)
                    open.remove(batch.topic, batch)
                    executing[batch.topic] = batch
                    return batch
                }
                if (closing && queue.isEmpty()) return null
                if (oldest != null) changed.awaitNanos(delay)
                else if (changed.awaitNanos(5_000_000_000L) <= 0 && !closing && open.isEmpty() && queue.isEmpty()) {
                    // An idle sender must not keep an abandoned publisher alive.
                    senders.remove(Thread.currentThread())
                    return null
                }
            }
        }
    }

    private fun sendLoop() {
        while (true) {
            val batch = try { takeBatch() } catch (_: InterruptedException) {
                // A pool can leave its thread interrupted. Only the queue decides when to retire.
                continue
            } ?: return
            try {
                val operation = telemetry?.sending(batch)
                execute(batch, operation)
                operation?.finish(batch.work.failure())
            } catch (error: Throwable) {
                // Only the JVM itself can fail here. The receipts must still learn it.
                batch.work.reject(error)
            }
            lock.withLock {
                executing.remove(batch.topic)
                buffered -= batch.bytes
                batch.leave()
                changed.signalAll()
            }
        }
    }

    /**
     * Seal pending sends and wait for the admitted prefix, by default for 30 seconds.
     * [TimeoutException] and [InterruptedException] stop the wait. Failed sends do not fail this wait.
     * Call [SendFuture.get] on every receipt before committing dependent work. Observer stages may still be running.
     */
    @JvmOverloads
    @Throws(TimeoutException::class, InterruptedException::class)
    public fun flush(timeout: Duration = Duration.ofSeconds(30)) {
        require(!timeout.isNegative) { "Use a nonnegative flush timeout." }
        val deadline = System.nanoTime() + NANOSECONDS.convert(timeout)
        val prefix = lock.withLock {
            sealAll()
            // Different topics can finish out of order. Snapshot only admitted work.
            (executing.values + queue).map { it.work.result }
        }
        for (result in prefix) {
            try {
                result.get(deadline - System.nanoTime(), NANOSECONDS)
            } catch (_: ExecutionException) {
                // The receipt carries the failure.
            } catch (_: TimeoutException) {
                throw TimeoutException("Flush incomplete. Check the pending receipts.")
            }
        }
    }

    /** Drain and close with the default 30-second wait. Interruption restores the flag
     * and throws [TimeoutException]. Clear the interrupt before calling close again. */
    @Throws(TimeoutException::class)
    public override fun close(): Unit = closeWithDefaultTimeout(::close)

    /**
     * Refuse new work, drain sends and wait for workers and caller transactions to leave this handle.
     * Timeout fails unresolved receipts. After [TimeoutException] or [InterruptedException] call close again before closing the pool.
     */
    @Throws(TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        var left = NANOSECONDS.convert(timeout)
        require(left >= 0) { "Use a nonnegative close timeout." }
        val threads = lock.withLock {
            closing = true
            maintenance?.stop()
            telemetry?.close()
            sealAll()
            changed.signalAll()
            while (immediate.isNotEmpty() || callers != 0 || executing.isNotEmpty() || queue.isNotEmpty()) {
                if (left <= 0) {
                    val error = TimeoutException("Publisher still closing. Call close again to join remaining work.")
                    immediate.forEach { it.work.reject(error) }
                    groups.values.forEach { it.wakeAll() }
                    executing.values.forEach { it.work.reject(error) }
                    queue.forEach { it.work.reject(error) }
                    queue.clear()
                    changed.signalAll()
                    throw error
                }
                left = changed.awaitNanos(left)
            }
            senders
        }
        val deadline = System.nanoTime() + left
        for (thread in threads) {
            if (!thread.join(Duration.ofNanos((deadline - System.nanoTime()).coerceAtLeast(0)))) {
                throw TimeoutException("Sender still closing. Call close again.")
            }
        }
        maintenance?.await(deadline)
    }
}
