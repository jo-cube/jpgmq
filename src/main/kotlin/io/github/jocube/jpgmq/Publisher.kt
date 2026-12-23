package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.function.BiConsumer
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.concurrent.withLock

// Bound active workers and connection requests even for an unpooled DataSource.
private const val MAX_IMMEDIATE = 64

private fun failed(cause: Throwable) = PublicationException(PublicationOutcome.NOT_COMMITTED, cause)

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
    val outcome = if (rejected) PublicationOutcome.NOT_COMMITTED else PublicationOutcome.UNKNOWN
    return PublicationException(outcome, cause)
}

internal class Work {
    val result = CompletableFuture<List<PublishedRecord>>()
    private var dispatched = false

    fun execute(statement: PreparedStatement): ResultSet {
        synchronized(this) {
            check(!result.isDone) { "Publisher closed before execution." }
            dispatched = true
        }
        // Only execution can report a server rejection. Decoding and release
        // can also fail with SQL states such as 22003 after a successful write.
        return try { statement.executeQuery() } catch (error: SQLException) {
            throw executionFailure(error)
        }
    }

    @Synchronized fun reject(error: Throwable) {
        result.completeExceptionally(when {
            !dispatched -> failed(error)
            error is PublicationException -> error
            else -> PublicationException(PublicationOutcome.UNKNOWN, error)
        })
    }
}

public class Publisher @JvmOverloads constructor(
    private val dataSource: DataSource,
    private val config: PublisherConfig = PublisherConfig(),
) : AutoCloseable {
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val active = mutableSetOf<Work>()
    private var callers = 0
    private var closing = false
    private val next = AtomicInteger()
    private val warned = AtomicBoolean()
    private val logger = LoggerFactory.getLogger(Publisher::class.java)

    private fun warn() {
        if (warned.compareAndSet(false, true)) runCatching {
            logger.warn("synchronous_commit is off. PostgreSQL may lose confirmed messages after a crash.")
        }
    }

    private fun prepare(records: List<PublishRecord>): List<Message> = try {
        require(records.size <= MAX_RECORDS) { "Too many records in one call." }
        var bytes = 0
        records.map {
            require(it.topic == records.first().topic) { "Publish one topic per call." }
            Message(it).also { message ->
                bytes += message.bytes
                require(bytes <= MAX_CALL_BYTES) { "Call exceeds 16 MiB." }
            }
        }
    } catch (error: IllegalArgumentException) {
        throw failed(error)
    }

    @Throws(PublicationException::class, PublishInterruptedException::class)
    public fun publish(record: PublishRecord): PublishedRecord = publish(listOf(record)).single()

    @Throws(PublicationException::class, PublishInterruptedException::class)
    public fun publish(records: List<PublishRecord>): List<PublishedRecord> {
        val messages = prepare(records)
        val work = Work()
        lock.withLock {
            ensureOpen()
            if (messages.isEmpty()) return emptyList()
            awaitCapacity("Immediate publish limit reached") { active.size >= MAX_IMMEDIATE }
            active.add(work)
            try {
                Thread.ofVirtual().name("jpgmq-publish").start {
                    try { execute(work, messages) } finally {
                        lock.withLock { active.remove(work); changed.signalAll() }
                    }
                }
            } catch (error: Throwable) {
                active.remove(work)
                throw failed(error)
            }
        }
        try {
            return work.result.get()
        } catch (_: InterruptedException) {
            throw PublishInterruptedException(object : Future<List<PublishedRecord>> by work.result {
                override fun cancel(mayInterruptIfRunning: Boolean) = false
            })
        } catch (failure: ExecutionException) {
            throw failure.cause!!
        }
    }

    /** The returned offsets remain provisional until the caller commits. */
    @Throws(PublicationException::class)
    public fun publish(connection: Connection, records: List<PublishRecord>): List<PublishedRecord> {
        val messages = prepare(records)
        lock.withLock { ensureOpen(); callers++ }
        try {
            require(!connection.autoCommit) { "Caller publishing requires autoCommit=false." }
            if (messages.isEmpty()) return emptyList()
            return Append(messages, next).execute(connection, PreparedStatement::executeQuery, ::warn)
        } catch (error: Throwable) {
            throw failed(error)
        } finally {
            lock.withLock { callers--; changed.signalAll() }
        }
    }

    private fun execute(work: Work, messages: List<Message>) {
        try {
            val append = Append(messages, next)
            val loan = dataSource.connection
            try {
                require(loan.autoCommit) { "Publisher pool requires autoCommit=true." }
                require(!loan.isReadOnly) { "Publisher pool requires a writable connection." }
                work.result.complete(append.execute(loan, work::execute, ::warn))
            } finally {
                runCatching { loan.closeBorrowed() }.onFailure { logger.warn("Failed to release a publisher connection.", it) }
            }
        } catch (error: Throwable) {
            work.reject(error)
        }
    }

    private fun ensureOpen() {
        if (closing) throw failed(IllegalStateException("Publisher closed."))
    }

    private inline fun awaitCapacity(reason: String, full: () -> Boolean) {
        var left = config.maxBlock.toNanos()
        ensureOpen()
        while (full()) {
            if (left <= 0) throw failed(TimeoutException("$reason for ${config.maxBlock}."))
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
    private val open = linkedMapOf<Topic, Batch>()
    private val queue = ArrayDeque<Batch>()
    private var buffered = 0L
    private var sender: Thread? = null
    private var executing: Batch? = null

    @JvmOverloads
    @Throws(PublicationException::class, PublishInterruptedException::class)
    public fun send(record: PublishRecord, callback: BiConsumer<PublishedRecord?, Throwable?>? = null): SendFuture {
        val message = try { Message(record) } catch (error: IllegalArgumentException) { throw failed(error) }
        if (message.charge > config.bufferMemory) throw failed(IllegalArgumentException("Message exceeds bufferMemory."))
        val receipt = lock.withLock {
            awaitCapacity("Buffer full") {
                val full = config.bufferMemory - buffered < message.charge
                if (full) open.values.forEach(::ready)
                full
            }
            if (sender == null) sender = Thread.ofVirtual().name("jpgmq-send").start(::sendLoop)
            val previous = open[message.topic]
            val batch = if (previous != null && previous.accepts(message)) previous else {
                if (previous != null) {
                    ready(previous)
                    open.remove(message.topic) // A replacement starts a new linger interval at the tail.
                }
                Batch(message.topic).also {
                    open[message.topic] = it
                    changed.signalAll()
                }
            }
            buffered += message.charge
            val result = batch.add(message)
            if (batch.messages.size == 500 || batch.bytes >= config.batchSize) ready(batch)
            result
        }
        if (callback != null) receipt.toCompletableFuture().whenCompleteAsync(callback) { task -> Thread.startVirtualThread(task) }
        return receipt
    }

    private fun ready(batch: Batch) {
        if (!batch.queued) {
            batch.queued = true
            queue.addLast(batch)
            changed.signalAll()
        }
    }

    private fun sealAll() {
        open.values.forEach(::ready)
        open.clear()
    }

    private fun takeBatch(): Batch? = lock.withLock {
        while (true) {
            val oldest = open.values.firstOrNull()
            val delay = if (oldest == null) 0 else config.linger.toNanos() - (System.nanoTime() - oldest.started)
            if (oldest != null && delay <= 0) ready(oldest)
            if (queue.isNotEmpty()) break
            if (closing) return null
            if (oldest == null) changed.await() else changed.awaitNanos(delay)
        }
        queue.removeFirst().also {
            open.remove(it.topic, it)
            executing = it
        }
    }

    private fun sendLoop() {
        while (true) {
            val batch = takeBatch() ?: return
            execute(batch.work, batch.messages)
            lock.withLock {
                executing = null
                buffered -= batch.bytes
                changed.signalAll()
            }
        }
    }

    /** Waits for the admitted prefix. Individual storage outcomes belong to the receipts. */
    @JvmOverloads
    @Throws(TimeoutException::class, InterruptedException::class)
    public fun flush(timeout: Duration = Duration.ofSeconds(30)) {
        val nanos = timeout.toNanos()
        val result = lock.withLock {
            sealAll()
            // The tail covers the entire prefix, ahead of all later admissions.
            (queue.lastOrNull() ?: executing ?: return).work.result
        }
        try {
            result.get(nanos, NANOSECONDS)
        } catch (_: ExecutionException) {
            // A failed send is complete. Its receipt carries the failure.
        } catch (_: TimeoutException) {
            throw TimeoutException("Flush incomplete. Check the pending receipts.")
        }
    }

    @Throws(TimeoutException::class, InterruptedException::class)
    public override fun close(): Unit = close(Duration.ofSeconds(30))

    @Throws(TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        var left = timeout.toNanos()
        require(left >= 0)
        val thread = lock.withLock {
            closing = true
            sealAll()
            changed.signalAll()
            while (active.isNotEmpty() || callers != 0 || executing != null || queue.isNotEmpty()) {
                if (left <= 0) {
                    val error = TimeoutException("Publisher still closing. Call close again to join remaining work.")
                    active.forEach { it.reject(error) }
                    executing?.work?.reject(error)
                    queue.forEach { it.work.reject(error) }
                    queue.clear()
                    changed.signalAll()
                    throw error
                }
                left = changed.awaitNanos(left)
            }
            sender
        }
        if (thread != null && !thread.join(Duration.ofNanos(left.coerceAtLeast(0)))) {
            throw TimeoutException("Sender still closing. Call close again.")
        }
    }
}
