package io.github.jocube.jpgmq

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

/**
 * Use a consumer from one thread at a time. Only [wakeup] and [close] may run concurrently; other overlapping calls
 * throw [IllegalStateException]. Inside a rebalance listener callback, the same thread may call inspection methods,
 * offset queries, [pause], [resume], commit, or seek, but not [poll], [subscribe], or [close]. After close, only
 * [wakeup] and repeated [close] are allowed; all other calls throw [IllegalStateException]. Database work runs on one
 * background thread while heartbeats renew the lease separately. Listener and effects callbacks run on the calling
 * thread and propagate any error they throw. Configure finite pool and driver timeouts. Asking for the position or lag
 * of an unassigned partition throws [IllegalArgumentException].
 */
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
    private val admission = Admission()
    private var wake = false
    private var reading: CompletableFuture<Unit>? = null
    private val maxPause = minOf(config.fetchMaxWait.toNanos(), config.maxPollInterval.toNanos() / 3)
    private val initialPause = minOf(10_000_000L, maxPause)
    private var backoff = initialPause

    private enum class Phase { NEW, OPEN, CLOSING, STOPPING, LEAVING }
    private enum class Callback { NONE, LISTENER, NESTED }

    // Protected by lock; phase is volatile for telemetry's unlocked close check.
    private class Admission {
        @Volatile var phase: Phase = Phase.NEW
            private set
        var owner: Thread? = null
            private set
        var callback: Callback = Callback.NONE
        var leaving: CompletableFuture<Unit>? = null
            private set

        val isClosing: Boolean get() = phase >= Phase.CLOSING
        val isLeaving: Boolean get() = phase >= Phase.LEAVING

        fun open() {
            check(!isClosing) { "Consumer closed." }
            check(phase == Phase.NEW) { "Already subscribed." }
            phase = Phase.OPEN
        }

        fun enter(current: Thread, nested: Boolean): Boolean {
            if (owner === current && callback == Callback.LISTENER) {
                check(nested) { "Cannot poll, subscribe or close inside a rebalance callback." }
                callback = Callback.NESTED
                return true
            }
            check(!isClosing) { "Consumer closed." }
            check(owner == null) { "Concurrent consumer use. Only wakeup and close can run during another call." }
            owner = current
            return false
        }

        fun exit(nested: Boolean): Boolean {
            if (nested) {
                callback = Callback.LISTENER
                return false
            }
            owner = null
            return shouldStartLeave()
        }

        fun beginClose(current: Thread) {
            check(owner !== current) { "Cannot close inside a consumer call or rebalance callback." }
            if (phase < Phase.CLOSING) phase = Phase.CLOSING
        }

        fun beginCloseCallbacks(current: Thread): Boolean {
            if (isLeaving) return false
            owner = current
            return true
        }

        fun endCloseCallbacks() {
            owner = null
        }

        fun beginStopping(): Boolean {
            if (phase < Phase.STOPPING) phase = Phase.STOPPING
            return shouldStartLeave()
        }

        fun markLeaving(future: CompletableFuture<Unit>) {
            leaving = future
            phase = Phase.LEAVING
        }

        private fun shouldStartLeave(): Boolean = phase == Phase.STOPPING && owner == null
    }

    /** Subscribe once. The first poll joins the group. */
    public fun subscribe(topic: Topic): Unit = subscribe(listOf(topic))

    /** Subscribe with synchronous assignment callbacks on poll and close. */
    public fun subscribe(topic: Topic, listener: ConsumerRebalanceListener): Unit = subscribe(listOf(topic), listener)

    /**
     * Copy a nonempty set of distinct topics or throw [IllegalArgumentException]. A second subscription throws
     * [IllegalStateException]. Joining waits for poll.
     */
    @JvmOverloads
    public fun subscribe(topics: Collection<Topic>, listener: ConsumerRebalanceListener? = null): Unit = exclusive {
        val ordered = topics.sortedBy { it.id }
        require(ordered.isNotEmpty() && ordered.distinctBy { it.id }.size == ordered.size) {
            "Subscribe to one or more distinct topics."
        }
        lock.withLock {
            admission.open()
            val state = Consumption(dataSource, config, ordered, listener, telemetry = telemetry)
            subscription = state
            val interval = config.heartbeatInterval
            val owner = java.lang.ref.WeakReference(state)
            val timer = heartbeats
            detached {
                timer.scheduleWithFixedDelay({
                    val live = owner.get()
                    if (live == null) timer.shutdown()
                    else for (attempt in 1..2) {
                        if (live.stopping) break
                        try {
                            live.heartbeat()
                            break
                        } catch (error: Exception) {
                            if (attempt == 2) warning(Consumer::class.java, "Heartbeat failed twice. Poll will check membership.", error)
                        }
                    }
                }, interval, interval, NANOSECONDS)
            }
            if (config.automaticCleanup) maintenance = automaticCleanup(dataSource, telemetry = telemetry)
        }
    }

    /**
     * Deliver up to [ConsumerConfig.Options.maxPollRecords] in partition order. Zero waits for one attempt, a positive
     * timeout may leave a read running. Throws [InterruptedException] or [WakeupException] on cancellation,
     * [SQLException] on database errors including [ExpiredMessagesException] and [DataLossException]. Subscribe
     * first.
     */
    @Throws(InterruptedException::class, SQLException::class)
    public fun poll(timeout: Duration): ConsumerBatch = exclusive {
        require(!timeout.isNegative) { "Use a nonnegative timeout." }
        val started = System.nanoTime()
        val state = subscribed()
        rested = 0
        val batch = try { read(state, if (timeout.isZero) null else started + NANOSECONDS.convert(timeout)) } catch (error: Throwable) {
            if (error !is WakeupException && error !is InterruptedException && !admission.isClosing) {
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
        admission.callback = Callback.LISTENER
        lock.unlock()
        try { state.notify(event, closing) } finally {
            lock.lock()
            admission.callback = Callback.NONE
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
        try { read.result() } catch (error: Throwable) {
            subscribed().snapshot()
            if (error is SQLException && error.sqlState == "42P01") {
                throw SQLException("${error.diagnostic()} A subscribed topic may have been deleted. Check the subscription.", error.sqlState, error)
            }
            throw error
        }
        return true
    }

    private fun checkPoll() {
        check(!admission.isClosing) { "Consumer closed." }
        if (Thread.interrupted()) throw InterruptedException()
        if (wake) {
            wake = false
            throw WakeupException()
        }
    }

    /**
     * Last observed assignment after subscribing, empty before joining. Throws [IllegalStateException] before
     * [subscribe] or after close. Inspection is local and does not prove continued ownership.
     */
    public fun assignment(): Set<TopicPartition> = inspect { view.assignment() }

    /** Local next delivery offset for an assigned partition. */
    public fun position(partition: TopicPartition): Long = inspect { view.progress(partition).position }

    /** Last observed durable next offset for an assigned partition. */
    public fun committed(partition: TopicPartition): Long = inspect { view.progress(partition).saved }

    /** Last observed head minus local position for an assigned partition. May include gaps or be negative after a seek. */
    public fun currentLag(partition: TopicPartition): Long = inspect { view.progress(partition).lag }

    /** Query retained starting offsets without joining or moving. Throws [SQLException] on database failure. */
    @Throws(SQLException::class)
    public fun beginningOffsets(partitions: Collection<TopicPartition>): Map<TopicPartition, Long> =
        offsets(partitions, Boundary.BEGINNING)

    /** Query exclusive heads without joining or moving. Throws [SQLException] on database failure. */
    @Throws(SQLException::class)
    public fun endOffsets(partitions: Collection<TopicPartition>): Map<TopicPartition, Long> =
        offsets(partitions, Boundary.END)

    /**
     * The first retained message stored at or after the given time, or null if there is none.
     * Uses the database clock. Clock rollback can hide earlier matches. Throws [SQLException] on query failure.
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

    /** Suspend local delivery without giving up ownership. An unassigned partition throws [IllegalArgumentException]. */
    public fun pause(partitions: Collection<TopicPartition>): Unit = changePause(partitions, true)
    /** Resume local delivery. An unassigned partition throws [IllegalArgumentException]. */
    public fun resume(partitions: Collection<TopicPartition>): Unit = changePause(partitions, false)
    /** Snapshot of paused partitions. No database access. */
    public fun paused(): Set<TopicPartition> = inspect { view.paused() }

    private fun changePause(partitions: Collection<TopicPartition>, pause: Boolean): Unit = exclusive(nested = true) {
        val state = subscribed()
        require(state.view.assignment().containsAll(partitions)) { "Pause and resume require assigned partitions." }
        if (reading != null) state.view.deferPause(partitions, pause)
        else {
            state.pause(partitions, pause)
            state.snapshot()
        }
    }

    /**
     * True when [partition] is an assigned compacted partition whose state has been read from the beginning through
     * the latest observed head and compaction point, with every delivered record acknowledged. Returns false after an
     * arbitrary seek until [seekToBeginning] restarts the partition, or while a read error or unresolved commit is
     * pending. Requires a subscription with at least one compacted topic.
     */
    public fun isCaughtUp(partition: TopicPartition): Boolean = inspect { view.caughtUp(partition) }

    /**
     * True when at least one compacted partition is assigned and every assigned compacted partition satisfies
     * [isCaughtUp]. Requires a subscription with at least one compacted topic.
     */
    public fun isCaughtUp(): Boolean = inspect { view.caughtUp(null) }

    private fun <T> inspect(action: Consumption.() -> T): T = exclusive(nested = true) {
        subscribed().action()
    }

    /** Interrupt the current or next poll from any thread. Leaves outstanding database work running. */
    public fun wakeup(): Unit = lock.withLock {
        wake = true
        changed.signalAll()
    }

    /** Save through all deliveries. A failed or invalidated acknowledgement throws [CommitException]. */
    @Throws(CommitException::class)
    public fun commit(): Unit = save(null)

    /**
     * Save progress through this batch and everything delivered before it, even if this batch is empty. An empty batch
     * returned because a poll timed out or deferred a rebalance callback carries no progress and does nothing.
     * [CommitException] reports a rejected or uncertain write.
     */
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

    /**
     * Run [block] on this thread and save progress in the same transaction for the partitions in [batch] (or
     * partitions that advanced past compacted gaps in an empty batch). Pass each batch with progress in delivery
     * order. Without records or skips there is no transaction and [block] does not run. Unlike plain [commit], uncommitted
     * records on other partitions are not saved here, so do not mix this method with plain empty commits. Errors
     * thrown by [block] roll back and propagate. Database failures throw [SQLException], including [CommitException]
     * when the write fails or its outcome is unknown.
     */
    @Throws(SQLException::class)
    public fun commit(batch: ConsumerBatch, block: ConsumerEffects): Unit = settle(batch) { operation ->
        // Check admission and subscription, but never start a worker that cannot offer a connection.
        if (batch.isEmpty() && batch.starts.isEmpty()) return@settle inspect { false }
        operation?.start().during { withEffects(block) { action -> effects(batch, action) } }
        true
    }

    /** Clear state on this thread and restart atomically. Same error and ownership rules as the collection overload. */
    @Throws(SQLException::class)
    public fun seekToBeginning(partition: TopicPartition, block: ConsumerEffects): Unit =
        seekToBeginning(listOf(partition), block)

    /**
     * Clear state on this thread and durably restart assigned partitions in one transaction. Retires outstanding
     * batches. Block errors roll back and propagate. Throws [SQLException] on failure and [IllegalArgumentException]
     * for empty or unassigned selections.
     */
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

    /**
     * Save a new next offset immediately and retire all batches. Finish and save any work delivered before a forward
     * target or gap first, because the seek saves a position behind it. Throws [IllegalArgumentException] for negative
     * offsets or unassigned partitions and [SQLException] on write failure.
     */
    @Throws(SQLException::class)
    public fun seek(partition: TopicPartition, offset: Long): Unit = write { seek(listOf(partition), null, offset) }

    /** Restart one assigned partition at the retention floor. As for [seek], the change is durable. */
    @Throws(SQLException::class)
    public fun seekToBeginning(partition: TopicPartition): Unit = seekToBeginning(listOf(partition))

    /**
     * Atomically restart at the retention floors. Retires all batches. Throws [IllegalArgumentException] for empty or
     * unassigned selections and [SQLException] on failure.
     */
    @Throws(SQLException::class)
    public fun seekToBeginning(partitions: Collection<TopicPartition>): Unit = write { seek(partitions, Boundary.BEGINNING) }

    /**
     * Skip to the current head of an assigned partition. As for [seek], the change is durable and saves a position
     * behind earlier deliveries, so save finished work first.
     */
    @Throws(SQLException::class)
    public fun seekToEnd(partition: TopicPartition): Unit = seekToEnd(listOf(partition))

    /**
     * Atomically skip to the current heads. Retires all batches. Save earlier delivered work first, because the seek
     * saves a position behind it. Throws [IllegalArgumentException] for empty or unassigned selections and
     * [SQLException] on failure.
     */
    @Throws(SQLException::class)
    public fun seekToEnd(partitions: Collection<TopicPartition>): Unit = write { seek(partitions, Boundary.END) }

    private fun subscribed() = checkNotNull(subscription) { "Subscribe first." }

    private inline fun <T> exclusive(nested: Boolean = false, action: () -> T): T {
        val current = Thread.currentThread()
        val inside = lock.withLock { admission.enter(current, nested) }
        try { return action() } finally {
            lock.withLock {
                if (admission.exit(inside)) startLeave()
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
        check(!admission.isLeaving) { "Consumer closed." }
        val future = CompletableFuture<Unit>()
        val caller = telemetry?.current()
        worker.execute {
            try { caller.during(action); future.complete(Unit) } catch (error: Throwable) { future.fail(error) }
            finally { lock.withLock { changed.signalAll() } }
        }
        return future
    }

    /** Leave without committing. Wait up to 30 seconds. Interruption restores the flag
     * and throws [TimeoutException]. Clear the interrupt before calling close again. */
    @Throws(SQLException::class, TimeoutException::class)
    override fun close(): Unit = closeWithDefaultTimeout(::close)

    /**
     * Stop polling, run remaining callbacks on this thread and leave without auto-commit. A deadline cannot preempt
     * callbacks. Retry close after [TimeoutException] or [InterruptedException]. Leave failures can throw
     * [SQLException].
     */
    @Throws(SQLException::class, TimeoutException::class, InterruptedException::class)
    public fun close(timeout: Duration) {
        require(!timeout.isNegative) { "Use a nonnegative timeout." }
        val end = System.nanoTime() + NANOSECONDS.convert(timeout)
        var failure: Throwable? = null
        val done = lock.withLock {
            admission.beginClose(Thread.currentThread())
            maintenance?.stop()
            telemetry?.close()
            changed.signalAll()
            try {
                while (admission.owner != null) awaitClose(end)
                val state = subscription
                if (state?.notices != null && admission.beginCloseCallbacks(Thread.currentThread())) {
                    try { failure = notifyClose(state, end) } finally {
                        admission.endCloseCallbacks()
                        changed.signalAll()
                    }
                }
            } finally {
                // A timeout or interrupt may leave no caller to finish
                // shutdown. The active call may still need the worker.
                subscription?.stopping = true
                heartbeats.shutdown()
                if (admission.beginStopping()) startLeave()
            }
            checkNotNull(admission.leaving)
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
        val future = submit { subscription?.leave() }
        admission.markLeaving(future)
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
            if (lock.withLock { !admission.isLeaving }) {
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
