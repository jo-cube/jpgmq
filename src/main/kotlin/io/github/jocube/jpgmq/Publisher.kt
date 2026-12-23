package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.concurrent.withLock

internal fun failed(cause: Throwable, dispatched: Boolean = false): PublicationException {
    // Only a positive rejection proves rollback after auto-commit execution starts.
    val state = (cause as? SQLException)?.sqlState
    val rejected = state?.take(2) in setOf("22", "23", "25", "40", "42", "P0") || state == "57014"
    val outcome = if (dispatched && !rejected) PublicationOutcome.UNKNOWN else PublicationOutcome.NOT_COMMITTED
    return PublicationException(outcome, cause)
}

internal class Work {
    val result = CompletableFuture<List<PublishedRecord>>()
    private var dispatched = false

    @Synchronized fun dispatch() {
        check(!result.isDone) { "Publisher closed before execution." }
        dispatched = true
    }

    @Synchronized fun reject(error: Throwable) {
        result.completeExceptionally(failed(error, dispatched))
    }
}

public class Publisher(dataSource: DataSource) : AutoCloseable {
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val active = mutableSetOf<Work>()
    private var callers = 0
    private var closing = false
    private val loans = ConnectionLoans(dataSource) {}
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

    public fun publish(record: PublishRecord): PublishedRecord = publish(listOf(record)).single()

    public fun publish(records: List<PublishRecord>): List<PublishedRecord> {
        val messages = prepare(records)
        val work = Work()
        lock.withLock {
            ensureOpen()
            if (messages.isEmpty()) return emptyList()
            if (active.size >= 64) throw failed(IllegalStateException("64 immediate publishes in flight."))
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
            throw PublishInterruptedException(work.result.copy())
        } catch (failure: ExecutionException) {
            throw failure.cause!!
        }
    }

    /** The returned offsets remain provisional until the caller commits. */
    public fun publish(connection: Connection, records: List<PublishRecord>): List<PublishedRecord> {
        val messages = prepare(records)
        lock.withLock { ensureOpen(); callers++ }
        try {
            require(!connection.autoCommit) { "Caller publishing requires autoCommit=false." }
            if (messages.isEmpty()) return emptyList()
            return Append(messages, next).execute(connection, {}, ::warn)
        } catch (error: Throwable) {
            throw failed(error)
        } finally {
            lock.withLock { callers--; changed.signalAll() }
        }
    }

    private fun execute(work: Work, messages: List<Message>) {
        try {
            val append = Append(messages, next)
            val loan = loans.connection
            try {
                require(loan.autoCommit) { "Publisher pool requires autoCommit=true." }
                require(!loan.isReadOnly) { "Publisher pool requires a writable connection." }
                work.result.complete(append.execute(loan, work::dispatch, ::warn))
            } finally {
                runCatching { loan.close() }.onFailure { logger.warn("Failed to release a publisher connection.", it) }
            }
        } catch (error: Throwable) {
            work.reject(error)
        }
    }

    private fun ensureOpen() {
        if (closing) throw failed(IllegalStateException("Publisher closed."))
    }

    public override fun close(): Unit = close(Duration.ofSeconds(30))

    public fun close(timeout: Duration) {
        var left = timeout.toNanos()
        lock.withLock {
            closing = true
            while (active.isNotEmpty() || callers != 0) {
                if (left <= 0) {
                    val error = TimeoutException("Publisher still closing. Call close again to join remaining work.")
                    active.forEach { it.reject(error) }
                    throw error
                }
                left = changed.awaitNanos(left)
            }
        }
    }
}
