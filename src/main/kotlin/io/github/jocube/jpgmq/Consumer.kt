package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.concurrent.withLock

public class WakeupException internal constructor() : RuntimeException("Consumer woken up.")

/** Synchronous application work inside the consumer's acknowledgement transaction. */
public fun interface ConsumerEffects {
    @Throws(SQLException::class)
    public fun apply(connection: Connection)
}

public class Consumer(
    private val dataSource: DataSource,
    private val config: ConsumerConfig,
) : AutoCloseable {
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val worker = Executors.newSingleThreadExecutor(Thread.ofVirtual().name("jpgmq-consumer").factory())
    private val heartbeats = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().name("jpgmq-heartbeat").factory())
    private var subscription: Consumption? = null
    private var busy = false
    private var wake = false
    private var leaving: CompletableFuture<Unit>? = null
    private var reading: CompletableFuture<Unit>? = null
    private val maxPause = minOf(config.fetchMaxWait.toNanos(), config.maxPollInterval.toNanos() / 3)
    private val initialPause = minOf(10_000_000L, maxPause)
    private var backoff = initialPause

    public fun subscribe(topic: Topic): Unit = subscribe(listOf(topic))

    public fun subscribe(topics: Collection<Topic>): Unit = exclusive {
        val ordered = topics.sortedBy { it.id }
        require(ordered.isNotEmpty() && ordered.distinctBy { it.id }.size == ordered.size) {
            "Subscribe to one or more distinct topics."
        }
        lock.withLock {
            check(leaving == null) { "Consumer closed." }
            check(subscription == null) { "Already subscribed." }
            val state = Consumption(dataSource, config, ordered)
            subscription = state
            val interval = config.heartbeatInterval
            heartbeats.scheduleWithFixedDelay({
                try { state.heartbeat() } catch (error: Exception) {
                    LoggerFactory.getLogger(Consumer::class.java).warn("Heartbeat failed. Poll will check membership.", error)
                }
            }, interval, interval, NANOSECONDS)
        }
    }

    /** Zero performs one immediate attempt. Waiting between attempts holds no connection. */
    @Throws(InterruptedException::class, SQLException::class)
    public fun poll(timeout: Duration): ConsumerBatch = exclusive {
        require(!timeout.isNegative)
        val end = if (timeout.isZero) null else System.nanoTime() + timeout.toNanos()
        val state = subscribed()
        lock.withLock {
            checkPoll()
            // An abandoned fetch must finish before the next worker can recheck ownership.
            reading?.let { if (!awaitRead(it, end)) return@exclusive emptyBatch() }
            var batch: ConsumerBatch
            do {
                checkPoll()
                if (state.canDrain()) return@exclusive state.handoff()
                val read = submit { state.fetch() }
                reading = read
                if (!awaitRead(read, end)) return@exclusive emptyBatch()
                checkPoll()
                batch = state.handoff()
                if (batch.isNotEmpty() || batch.starts.isNotEmpty() || end == null) {
                    backoff = initialPause
                    return@exclusive batch
                }
                val left = end - System.nanoTime()
                if (left <= 0) return@exclusive batch
                val pause = minOf(left, backoff)
                backoff = minOf(maxPause, backoff * 2)
                changed.awaitNanos(pause)
                checkPoll()
            } while (end - System.nanoTime() > 0)
            batch
        }
    }

    private fun Consumption.handoff(): ConsumerBatch = try { deliver() } finally { snapshot() }

    private fun emptyBatch() = ConsumerBatch(emptyList(), Any(), emptyMap())

    private fun awaitRead(read: CompletableFuture<Unit>, end: Long?): Boolean {
        while (!read.isDone) {
            checkPoll()
            if (end == null) changed.await() else {
                val remaining = end - System.nanoTime()
                if (remaining <= 0) return false
                changed.awaitNanos(remaining)
            }
        }
        reading = null
        try { read.result() } catch (error: Throwable) { subscribed().snapshot(); throw error }
        return true
    }

    private fun checkPoll() {
        check(leaving == null) { "Consumer closed." }
        if (Thread.interrupted()) throw InterruptedException()
        if (wake) {
            wake = false
            throw WakeupException()
        }
    }

    /** Local ownership as of the last completed assignment check. */
    public fun assignment(): Set<TopicPartition> = inspect { assignment() }

    /** Acknowledged through both the initial target and the last observed compaction boundary. */
    public fun isCaughtUp(partition: TopicPartition): Boolean = inspect { caughtUp(partition) }

    /** True for a nonempty assignment when every partition is caught up. */
    public fun isCaughtUp(): Boolean = inspect { caughtUp(null) }

    private fun <T> inspect(action: Consumption.() -> T): T = exclusive {
        subscribed().action()
    }

    public fun wakeup(): Unit = lock.withLock {
        wake = true
        changed.signalAll()
    }

    @Throws(CommitException::class)
    public fun commit(): Unit = write { commit(null) }

    @Throws(CommitException::class)
    public fun commit(batch: ConsumerBatch): Unit = write { commit(batch) }

    /** Run effects on this thread. The worker owns the connection outside the block. */
    @Throws(SQLException::class)
    public fun commit(batch: ConsumerBatch, block: ConsumerEffects): Unit =
        withEffects(block) { action -> effects(batch, action) }

    /** Clear application state and restart this partition in one transaction. */
    @Throws(SQLException::class)
    public fun seekToBeginning(partition: TopicPartition, block: ConsumerEffects): Unit =
        withEffects(block) { action -> seek(partition, null, true, action) }

    private fun withEffects(block: ConsumerEffects, operation: Consumption.((Connection) -> Unit) -> Unit): Unit = exclusive {
        val offered = CompletableFuture<Connection>()
        val returned = CompletableFuture<Unit>()
        val task = lock.withLock {
            val state = subscribed()
            submit {
                try {
                    state.operation { c ->
                        offered.complete(c)
                        returned.result()
                    }
                } finally { state.snapshot() }
            }
        }
        task.whenComplete { _, error -> if (error != null) offered.completeExceptionally(error) }
        try {
            Effects().run(offered.result(), block)
            returned.complete(Unit)
        } catch (error: Throwable) {
            returned.fail(error)
        }
        task.result()
    }

    @Throws(SQLException::class)
    public fun seek(partition: TopicPartition, offset: Long): Unit = write { seek(partition, offset, false) }

    @Throws(SQLException::class)
    public fun seekToBeginning(partition: TopicPartition): Unit = write { seek(partition, null, true) }

    @Throws(SQLException::class)
    public fun seekToEnd(partition: TopicPartition): Unit = write { seek(partition, null, false) }

    private fun subscribed() = checkNotNull(subscription) { "Subscribe first." }

    private inline fun <T> exclusive(action: () -> T): T {
        lock.withLock {
            check(leaving == null) { "Consumer closed." }
            check(!busy) { "Concurrent consumer use. Only wakeup and close can run during another call." }
            busy = true
        }
        try { return action() } finally { lock.withLock { busy = false; changed.signalAll() } }
    }

    private fun write(action: Consumption.() -> Unit) = exclusive {
        val task = lock.withLock {
            val state = subscribed()
            submit { try { state.action() } finally { state.snapshot() } }
        }
        task.result()
    }

    private fun submit(action: () -> Unit): CompletableFuture<Unit> {
        check(leaving == null) { "Consumer closed." }
        val future = CompletableFuture<Unit>()
        worker.execute {
            try { action(); future.complete(Unit) } catch (error: Throwable) { future.fail(error) }
            finally { lock.withLock { changed.signalAll() } }
        }
        return future
    }

    @Throws(SQLException::class, TimeoutException::class, InterruptedException::class)
    override fun close(): Unit = close(Duration.ofSeconds(30))

    @Throws(SQLException::class, TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        require(!timeout.isNegative)
        val end = System.nanoTime() + timeout.toNanos()
        val done = lock.withLock {
            leaving ?: run {
                heartbeats.shutdown()
                val task = submit { subscription?.leave() }
                leaving = task
                worker.shutdown()
                changed.signalAll()
                task
            }
        }
        if (!worker.awaitTermination(end - System.nanoTime(), NANOSECONDS) ||
            !heartbeats.awaitTermination(end - System.nanoTime(), NANOSECONDS)) {
            throw TimeoutException("Consumer still closing. Call close again to wait.")
        }
        done.result()
    }
}

// join rethrows a CompletionException verbatim. Always supply our own outer
// exception so unwrapping it preserves even a user-thrown CompletionException.
private fun CompletableFuture<*>.fail(error: Throwable) {
    completeExceptionally(CompletionException(error))
}

private fun <T> CompletableFuture<T>.result(): T = try {
    join()
} catch (error: CompletionException) {
    throw error.cause!!
}
