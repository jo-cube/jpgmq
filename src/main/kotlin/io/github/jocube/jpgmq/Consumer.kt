package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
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
    private val telemetry = Telemetry.open(config.openTelemetry, config.groupId)
    private val lock = ReentrantLock()
    private val changed = lock.newCondition()
    private val worker = Executors.newSingleThreadExecutor(Thread.ofVirtual().inheritInheritableThreadLocals(false).name("jpgmq-consumer").factory())
    private val heartbeats = Executors.newSingleThreadScheduledExecutor(Thread.ofVirtual().inheritInheritableThreadLocals(false).name("jpgmq-heartbeat").factory())
    private var maintenance: CleanupRegistry.Handle? = null
    private var subscription: Consumption? = null
    private var busy: Thread? = null
    private var callback: Thread? = null
    private var closing = false
    private var wake = false
    private var leaveWhenIdle = false
    private var leaving: CompletableFuture<Unit>? = null
    private var reading: CompletableFuture<Unit>? = null
    private val maxPause = minOf(config.fetchMaxWait.toNanos(), config.maxPollInterval.toNanos() / 3)
    private val initialPause = minOf(10_000_000L, maxPause)
    private var backoff = initialPause

    public fun subscribe(topic: Topic): Unit = subscribe(listOf(topic))

    public fun subscribe(topic: Topic, listener: ConsumerRebalanceListener): Unit = subscribe(listOf(topic), listener)

    @JvmOverloads
    public fun subscribe(topics: Collection<Topic>, listener: ConsumerRebalanceListener? = null): Unit = exclusive {
        val ordered = topics.sortedBy { it.id }
        require(ordered.isNotEmpty() && ordered.distinctBy { it.id }.size == ordered.size) {
            "Subscribe to one or more distinct topics."
        }
        lock.withLock {
            check(!closing) { "Consumer closed." }
            check(subscription == null) { "Already subscribed." }
            val state = Consumption(dataSource, config, ordered, listener, telemetry = telemetry)
            subscription = state
            val interval = config.heartbeatInterval
            val owner = java.lang.ref.WeakReference(state)
            val timer = heartbeats
            detached {
                timer.scheduleWithFixedDelay({
                    val live = owner.get()
                    if (live == null) timer.shutdown()
                    else try { live.heartbeat() } catch (error: Exception) {
                        LoggerFactory.getLogger(Consumer::class.java).warn("Heartbeat failed. Poll will check membership.", error)
                    }
                }, interval, interval, NANOSECONDS)
            }
            if (config.automaticCleanup) maintenance = automaticCleanup(dataSource, telemetry = telemetry)
        }
    }

    /** Zero performs one immediate attempt. Waiting between attempts holds no connection. */
    @Throws(InterruptedException::class, SQLException::class)
    public fun poll(timeout: Duration): ConsumerBatch = exclusive {
        require(!timeout.isNegative)
        val started = System.nanoTime()
        val state = subscribed()
        rested = 0
        val batch = try { read(state, if (timeout.isZero) null else started + timeout.toNanos()) } catch (error: Throwable) {
            if (error !is WakeupException && error !is InterruptedException && !closing) {
                telemetry?.failed(Call.POLL, System.nanoTime() - started - rested, error)
            }
            throw error
        }
        telemetry?.polled(batch, System.nanoTime() - started - rested)
        batch
    }

    private var rested = 0L

    private fun read(state: Consumption, end: Long?): ConsumerBatch {
        lock.withLock {
            checkPoll()
            // An abandoned fetch must finish before the next worker can recheck ownership.
            reading?.let { if (!awaitRead(it, end)) return emptyBatch() }
            var batch: ConsumerBatch
            var previous: Notice? = null
            do {
                checkPoll()
                if (state.canDrain()) return state.handoff()
                var continuation = false
                while (true) {
                    val read = submit { state.fetch(continuation) }
                    reading = read
                    if (!awaitRead(read, end)) return emptyBatch()
                    checkPoll()
                    val event = state.notice() ?: break
                    if (previous != null && event <= previous) {
                        state.snapshot()
                        return emptyBatch()
                    }
                    notify(state, event)
                    previous = event
                    continuation = true
                    checkPoll()
                }
                batch = state.handoff()
                if (batch.isNotEmpty() || batch.starts.isNotEmpty() || end == null) {
                    backoff = initialPause
                    return batch
                }
                val now = System.nanoTime()
                val left = end - now
                if (left <= 0) return batch
                val pause = minOf(left, backoff)
                backoff = minOf(maxPause, backoff * 2)
                changed.awaitNanos(pause)
                rested += System.nanoTime() - now
                checkPoll()
            } while (end - System.nanoTime() > 0)
            return batch
        }
    }

    // The outer call keeps exclusive admission. Only this thread can
    // enter a nested operation, and that operation cannot itself reenter.
    private fun notify(state: Consumption, event: Notice, closing: Boolean = false) {
        callback = Thread.currentThread()
        lock.unlock()
        try { state.notify(event, closing) } finally {
            lock.lock()
            callback = null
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
        subscribed().applyPauses()
        try { read.result() } catch (error: Throwable) { subscribed().snapshot(); throw error }
        return true
    }

    private fun checkPoll() {
        check(!closing) { "Consumer closed." }
        if (Thread.interrupted()) throw InterruptedException()
        if (wake) {
            wake = false
            throw WakeupException()
        }
    }

    /** Local ownership as of the last completed assignment check. */
    public fun assignment(): Set<TopicPartition> = inspect { assignment() }

    /** Next delivery position at the last handoff. */
    public fun position(partition: TopicPartition): Long = inspect { progress(partition).position }

    /** Last known durable position. */
    public fun committed(partition: TopicPartition): Long = inspect { progress(partition).saved }

    /** Last observed head minus local position, in offsets. */
    public fun currentLag(partition: TopicPartition): Long = inspect { progress(partition).lag }

    @Throws(SQLException::class)
    public fun beginningOffsets(partitions: Collection<TopicPartition>): Map<TopicPartition, Long> =
        offsets(partitions, Boundary.BEGINNING)

    @Throws(SQLException::class)
    public fun endOffsets(partitions: Collection<TopicPartition>): Map<TopicPartition, Long> =
        offsets(partitions, Boundary.END)

    /**
     * The first retained message stored at or after the given time, or null if there is none.
     * Times come from the database clock. See the guide for what holds after that clock was set back.
     */
    @Throws(SQLException::class)
    public fun offsetsForTimes(timestampsToSearch: Map<TopicPartition, Instant>): Map<TopicPartition, OffsetAndTimestamp?> {
        val wanted = timestampsToSearch.toMap()
        return look(wanted.keys) { searchTimes(it, wanted) }
    }

    private fun offsets(partitions: Collection<TopicPartition>, boundary: Boundary): Map<TopicPartition, Long> {
        val selected = partitions.toSet()
        return look(selected) { boundary.read(it, selected) }
    }

    private fun <T> look(partitions: Set<TopicPartition>, read: (Connection) -> Map<TopicPartition, T>): Map<TopicPartition, T> =
        exclusive(nested = true) {
            if (partitions.isEmpty()) return@exclusive emptyMap()
            lateinit var result: Map<TopicPartition, T>
            lock.withLock {
                submit { result = TimedSource(dataSource, config.requestTimeout).borrow(read) }
            }.result()
            result
        }

    public fun pause(partitions: Collection<TopicPartition>): Unit = changePause(partitions, true)
    public fun resume(partitions: Collection<TopicPartition>): Unit = changePause(partitions, false)
    public fun paused(): Set<TopicPartition> = inspect { paused() }

    private fun changePause(partitions: Collection<TopicPartition>, pause: Boolean): Unit = exclusive(nested = true) {
        val state = subscribed()
        require(state.assignment().containsAll(partitions)) { "Pause and resume require assigned partitions." }
        if (reading != null) state.deferPause(partitions, pause)
        else {
            state.pause(partitions, pause)
            state.snapshot()
        }
    }

    /** Acknowledged through both the initial target and the last observed compaction boundary. */
    public fun isCaughtUp(partition: TopicPartition): Boolean = inspect { caughtUp(partition) }

    /** True for a nonempty assignment when every partition is caught up. */
    public fun isCaughtUp(): Boolean = inspect { caughtUp(null) }

    private fun <T> inspect(action: Consumption.() -> T): T = exclusive(nested = true) {
        subscribed().action()
    }

    public fun wakeup(): Unit = lock.withLock {
        wake = true
        changed.signalAll()
    }

    @Throws(CommitException::class)
    public fun commit(): Unit = save(null)

    @Throws(CommitException::class)
    public fun commit(batch: ConsumerBatch): Unit = save(batch)

    private fun save(batch: ConsumerBatch?) = settle(batch) { operation ->
        var saved = false
        write { saved = commit(batch, operation) }
        saved
    }

    private inline fun settle(batch: ConsumerBatch?, action: (Telemetry.Settlement?) -> Boolean) {
        val operation = telemetry?.Settlement(batch)
        val saved = try { action(operation) } catch (error: Throwable) {
            operation?.finish(error)
            throw error
        }
        if (saved) operation?.finish(null)
    }

    /** Run effects on this thread. The worker owns the connection outside the block. */
    @Throws(SQLException::class)
    public fun commit(batch: ConsumerBatch, block: ConsumerEffects): Unit = settle(batch) { operation ->
        operation?.start().during { withEffects(block) { action -> effects(batch, action) } }
        true
    }

    /** Clear application state and restart this partition in one transaction. */
    @Throws(SQLException::class)
    public fun seekToBeginning(partition: TopicPartition, block: ConsumerEffects): Unit =
        seekToBeginning(listOf(partition), block)

    /** Clear state and restart all selected partitions in the same transaction. */
    @Throws(SQLException::class)
    public fun seekToBeginning(partitions: Collection<TopicPartition>, block: ConsumerEffects): Unit =
        withEffects(block) { action -> seek(partitions, Boundary.BEGINNING, action = action) }

    private fun withEffects(block: ConsumerEffects, operation: Consumption.((Connection) -> Unit) -> Unit): Unit = exclusive(nested = true) {
        val offered = CompletableFuture<Connection>()
        val returned = CompletableFuture<Unit>()
        val task = lock.withLock {
            val state = subscribed()
            submit {
                try {
                    state.applyPauses()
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
    public fun seek(partition: TopicPartition, offset: Long): Unit = write { seek(listOf(partition), null, offset) }

    @Throws(SQLException::class)
    public fun seekToBeginning(partition: TopicPartition): Unit = seekToBeginning(listOf(partition))

    @Throws(SQLException::class)
    public fun seekToBeginning(partitions: Collection<TopicPartition>): Unit = write { seek(partitions, Boundary.BEGINNING) }

    @Throws(SQLException::class)
    public fun seekToEnd(partition: TopicPartition): Unit = seekToEnd(listOf(partition))

    @Throws(SQLException::class)
    public fun seekToEnd(partitions: Collection<TopicPartition>): Unit = write { seek(partitions, Boundary.END) }

    private fun subscribed() = checkNotNull(subscription) { "Subscribe first." }

    private inline fun <T> exclusive(nested: Boolean = false, action: () -> T): T {
        val current = Thread.currentThread()
        val inside = lock.withLock {
            if (callback === current) {
                check(nested) { "Cannot poll, subscribe or close inside a rebalance callback." }
                callback = null
                true
            } else {
                check(!closing) { "Consumer closed." }
                check(busy == null) { "Concurrent consumer use. Only wakeup and close can run during another call." }
                busy = current
                false
            }
        }
        try { return action() } finally {
            lock.withLock {
                if (inside) callback = current else {
                    busy = null
                    if (leaveWhenIdle) startLeave()
                }
                changed.signalAll()
            }
        }
    }

    private fun write(action: Consumption.() -> Unit) = exclusive(nested = true) {
        val task = lock.withLock {
            val state = subscribed()
            submit { try { state.applyPauses(); state.action() } finally { state.snapshot() } }
        }
        task.result()
    }

    private fun submit(action: () -> Unit): CompletableFuture<Unit> {
        check(leaving == null) { "Consumer closed." }
        val future = CompletableFuture<Unit>()
        val caller = telemetry?.current()
        worker.execute {
            try { caller.during(action); future.complete(Unit) } catch (error: Throwable) { future.fail(error) }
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
        var failure: Throwable? = null
        val done = lock.withLock {
            check(busy !== Thread.currentThread() && callback !== Thread.currentThread()) {
                "Cannot close inside a consumer call or rebalance callback."
            }
            closing = true
            maintenance?.stop()
            telemetry?.close()
            changed.signalAll()
            try {
                while (busy != null) awaitClose(end)
                val state = subscription
                if (leaving == null && state?.notices != null) {
                    busy = Thread.currentThread()
                    try { failure = notifyClose(state, end) } finally {
                        busy = null
                        changed.signalAll()
                    }
                }
            } finally {
                // A timeout or interrupt may leave no caller to finish
                // shutdown. The active call may still need the worker.
                subscription?.stopping = true
                heartbeats.shutdown()
                leaveWhenIdle = true
                if (busy == null) startLeave()
            }
            checkNotNull(leaving)
        }
        if (!worker.awaitTermination(end - System.nanoTime(), NANOSECONDS) ||
            !heartbeats.awaitTermination(end - System.nanoTime(), NANOSECONDS)) {
            throw TimeoutException("Consumer still closing. Call close again to wait.")
        }
        maintenance?.await(end)
        try { done.result() } catch (error: Throwable) {
            if (failure == null) throw error
            if (error !== failure) failure.addSuppressed(error)
        }
        failure?.let { throw it }
    }

    private fun startLeave() {
        if (leaving != null) return
        leaving = submit { subscription?.leave() }
        worker.shutdown()
    }

    private fun awaitClose(end: Long) {
        val left = end - System.nanoTime()
        if (left <= 0) throw TimeoutException("Consumer still closing. Call close again to wait.")
        changed.awaitNanos(left)
    }

    private fun notifyClose(state: Consumption, end: Long): Throwable? {
        val check = submit {
            // A different closer can stop heartbeats while this caller
            // still waits. Only a queued leave retires this check.
            if (lock.withLock { leaving == null }) {
                state.applyPauses()
                state.prepareClose()
            }
        }
        while (!check.isDone) awaitClose(end)
        var failure = runCatching { check.result() }.exceptionOrNull()
        while (true) {
            val event = state.notice(closing = true) ?: break
            try { notify(state, event, closing = true) } catch (error: Throwable) {
                if (failure == null) failure = error else if (error !== failure) failure.addSuppressed(error)
            }
        }
        return failure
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
