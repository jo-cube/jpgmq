package io.github.jocube.jpgmq

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.UUID
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.coroutines.EmptyCoroutineContext

// Poll/commit are single-caller operations. Close may be called from another thread.
public class Consumer private constructor(
    private val dataSource: DataSource,
    private val topic: Topic,
    group: GroupConfig,
    scope: CoroutineScope?,
    private val bootstrapMode: BootstrapMode,
    private val processingTimeout: Duration,
) : AutoCloseable {
    public constructor(
        dataSource: DataSource, topic: Topic, group: GroupConfig, scope: CoroutineScope? = null,
        processingTimeout: Duration = Duration.ofMinutes(5),
    ) : this(dataSource, topic, group, scope, BootstrapMode.CONTINUE, processingTimeout)

    public companion object {
        /** Starts a new rebuild from empty application state; all group partitions must be inactive. */
        public fun bootstrap(
            dataSource: DataSource, topic: Topic, group: GroupConfig, scope: CoroutineScope? = null,
            processingTimeout: Duration = Duration.ofMinutes(5),
        ): Consumer = Consumer(dataSource, topic, group, scope, BootstrapMode.START, processingTimeout)

        /** Caller confirms materialized state is available and coordinates its writes across assigned owners. */
        public fun resumeBootstrap(
            dataSource: DataSource, topic: Topic, group: GroupConfig, scope: CoroutineScope? = null,
            processingTimeout: Duration = Duration.ofMinutes(5),
        ): Consumer = Consumer(dataSource, topic, group, scope, BootstrapMode.RESUME, processingTimeout)
    }

    private val processingTimeoutNanos = processingTimeout.let {
        require(it >= Duration.ofMillis(1) && it <= Duration.ofNanos(Long.MAX_VALUE)) {
            "Processing timeout must be between 1 ms and Long.MAX_VALUE nanoseconds."
        }
        it.toNanos()
    }
    private val lifecycle = SupervisorJob(scope?.coroutineContext?.get(Job))
    private val maintenanceScope = CoroutineScope((scope?.coroutineContext ?: EmptyCoroutineContext) + Dispatchers.IO + lifecycle)
    private val closed = AtomicBoolean()
    private val failed = AtomicReference<Throwable?>()
    private val wakeup = Semaphore(0)
    private val operation = ReentrantLock()
    private val connections = ConcurrentHashMap.newKeySet<Connection>()
    private val origin = Any()
    private val membership: GroupMember
    private val definition: ConsumerGroup
    private val maintenance: Job
    private var assigned: Map<Int, Long> = emptyMap()
    @Volatile private var poller: PartitionPoller? = null
    private var pending: ConsumerBatch? = null
    private var idle = false
    @Volatile private var processingStarted: Long? = null

    public val memberId: UUID get() = membership.id
    public val failure: Throwable? get() = failed.get()

    init {
        lifecycle.ensureActive()
        var registration: Pair<ConsumerGroup, GroupMember>? = null
        try {
            val joined = transaction { connection ->
                validateTopic(connection)
                val created = ConsumerGroups.create(connection, topic, group)
                if (bootstrapMode == BootstrapMode.START) GroupProgress.beginBootstrap(connection, created)
                val member = ConsumerGroups.join(connection, created)
                val progress = GroupProgress.bootstrapProgress(connection, created.id)
                if (bootstrapMode == BootstrapMode.CONTINUE) {
                    val expired = progress.filterValues { it.expired }.keys
                    if (expired.isNotEmpty()) throw BootstrapExpiredException(created.config.name, expired)
                    check(progress.values.none { !it.complete }) { "Bootstrap is unfinished; recover materialized state and use resumeBootstrap, or stop members and start a new bootstrap from empty state." }
                } else {
                    require(topic.config.compacted && progress.size == topic.config.partitionCount) { "No complete group bootstrap definition to resume." }
                    val owned = checkNotNull(ConsumerGroups.lockAssignments(connection, member))
                    GroupProgress.validateBootstrap(connection, created.id, owned.keys)
                }
                (created to member).also { registration = it }
            }
            definition = joined.first
            membership = joined.second
        } catch (error: Throwable) {
            lifecycle.cancel()
            registration?.let { registered ->
                try { transaction(cleanup = true) { ConsumerGroups.leave(it, registered.second) } }
                catch (cleanup: Throwable) { error.addSuppressed(cleanup) }
            }
            throw error
        }
        // Enter the finally block even if the supplied scope is cancelled during construction.
        maintenance = maintenanceScope.launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                val heartbeatNanos = maxOf(1, group.lease.toMillis() / 3) * 1_000_000
                var heartbeatAt = System.nanoTime()
                while (isActive) {
                    delay(maxOf(1, minOf(group.lease.toMillis(), processingTimeout.toMillis()) / 3))
                    if (operation.tryLock()) {
                        try { ensureRunning(); checkProcessingDeadline() } finally { operation.unlock() }
                    } else if (processingStarted?.let { System.nanoTime() - it >= processingTimeoutNanos } == true) {
                        // A paused foreground call must not keep renewing overdue ownership.
                        // Its transaction may finish; database lease expiry remains the backstop.
                        continue
                    }
                    // Short processing deadlines need only an in-memory check, not more heartbeats.
                    if (System.nanoTime() - heartbeatAt < heartbeatNanos) continue
                    runInterruptible(Dispatchers.IO) {
                        transaction { connection ->
                            if (ConsumerGroups.heartbeat(connection, membership) == null) {
                                throw OwnershipLostException("Consumer membership expired; create a new consumer.")
                            }
                        }
                        transaction { ConsumerGroups.reconcile(it, definition) }
                    }
                    heartbeatAt = System.nanoTime()
                }
            } catch (_: CancellationException) {
                // Cancellation is handled by the same cleanup path as explicit close.
            } catch (error: Throwable) {
                if (lifecycle.isActive && !closed.get()) rememberFailure(error)
            } finally {
                try {
                    withContext(NonCancellable + Dispatchers.IO) {
                        abortConnections()
                        try { transaction(cleanup = true) { ConsumerGroups.leave(it, membership) } }
                        catch (error: Throwable) { rememberFailure(error) }
                    }
                } finally {
                    lifecycle.cancel()
                    wakeup.release()
                }
            }
        }
    }

    public fun poll(
        maxRecords: Int = 256,
        maxBytes: Long = 1024 * 1024,
        wait: Duration = Duration.ofMillis(100),
    ): ConsumerBatch = Telemetry.measure("poll", topic, definition.config.name, io.opentelemetry.api.trace.SpanKind.CLIENT) { observation ->
        pollBatch(maxRecords, maxBytes, wait).also { observation?.received(it.records, it.bytes) }
    }

    private fun pollBatch(maxRecords: Int, maxBytes: Long, wait: Duration): ConsumerBatch = foreground {
        val limits = ReadLimits(maxRecords, maxBytes)
        require(!wait.isNegative) { "Wait must not be negative." }
        val waitNanos = wait.toNanos()
        check(pending == null) { "Commit the outstanding batch before polling again, or close to replay it later." }
        val started = System.nanoTime()
        while (true) {
            ensureRunning()
            val batch = try {
                val result = if (idle && verifiedEmpty()) ConsumerBatch(emptyList(), origin, emptyMap())
                    else transaction { connection -> readBatch(connection, limits) }
                // A post-commit interruption must discard staged cursors before the next poll.
                ensureRunning()
                result
            } catch (_: StaleOwnershipException) {
                resetPolling()
                // Membership can expire between assignment discovery and first initialization.
                try {
                    transaction { connection ->
                        if (ConsumerGroups.heartbeat(connection, membership) == null) {
                            val lost = OwnershipLostException("Consumer membership expired; create a new consumer.")
                            rememberFailure(lost)
                            lifecycle.cancel()
                            throw lost
                        }
                    }
                } catch (error: Throwable) {
                    operationalFailure(error)
                    throw error
                }
                ConsumerBatch(emptyList(), origin, emptyMap())
            } catch (error: RetentionGapException) {
                resetPolling()
                val failure = error.forGroup(definition.config.name)
                operationalFailure(failure)
                throw failure
            } catch (error: DeletionHistoryGapException) {
                resetPolling()
                val failure = error.forGroup(definition.config.name)
                operationalFailure(failure)
                throw failure
            } catch (error: Throwable) {
                resetPolling()
                operationalFailure(error)
                throw error
            }
            idle = batch.records.isEmpty() && batch.bootstrapCompletions.isEmpty()
            if (!idle) {
                pending = batch
                processingStarted = System.nanoTime()
                return@foreground batch
            }
            val remaining = waitNanos - (System.nanoTime() - started)
            if (remaining <= 0) return@foreground batch
            wakeup.tryAcquire(minOf(remaining, TimeUnit.MILLISECONDS.toNanos(100)), TimeUnit.NANOSECONDS)
        }
        @Suppress("UNREACHABLE_CODE")
        error("Unreachable")
    }

    public fun commit(batch: ConsumerBatch): Unit = Telemetry.measure("commit", topic, definition.config.name, io.opentelemetry.api.trace.SpanKind.CLIENT) { observation ->
        observation?.records = batch.records.size
        commitBatch(batch)
    }

    private fun commitBatch(batch: ConsumerBatch): Unit = foreground {
        require(batch.origin === origin) { "Batch belongs to a different consumer." }
        if (batch.records.isEmpty() && batch.bootstrapCompletions.isEmpty()) return@foreground
        check(batch.committed || pending === batch) { "Batch is no longer outstanding." }
        try {
            transaction(committing = true) { connection ->
                if (batch.committed) {
                    GroupProgress.initialize(connection, membership, batch.commits.mapValues { it.value.generation })
                } else {
                    GroupProgress.commit(connection, membership, batch.commits, batch.bootstrapCompletions)
                }
            }
            acknowledge(batch)
        } catch (error: StaleOwnershipException) {
            pending = null
            resetPolling() // Atomic rejection means even unchanged partitions must replay their uncommitted data.
            throw OwnershipLostException("Batch ownership was revoked or expired; poll again for current assignments.", error)
        } catch (error: RetentionGapException) {
            val failure = error.forGroup(definition.config.name)
            operationalFailure(failure)
            throw failure
        } catch (error: DeletionHistoryGapException) {
            val failure = error.forGroup(definition.config.name)
            operationalFailure(failure)
            throw failure
        } catch (error: Throwable) {
            if (error is ConsumerCommitException && error.outcome == ConsumerCommitOutcome.COMMITTED) acknowledge(batch)
            operationalFailure(error)
            throw error
        }
    }

    /** Durable group-cut status, not proof of local application state. Missing entries were never bootstrapped or were reset. */
    public fun bootstrapProgress(): Map<Int, BootstrapProgress> = foreground {
        try {
            transaction { java.util.Map.copyOf(GroupProgress.bootstrapProgress(it, definition.id)) }
        } catch (error: Throwable) {
            operationalFailure(error)
            throw error
        }
    }

    /** Extends currently owned unfinished partitions for one hour. Heartbeats do not renew bootstrap validity. */
    public fun renewBootstrap(): Map<Int, Instant> = foreground {
        try {
            transaction { connection ->
                val owned = ConsumerGroups.lockAssignments(connection, membership)
                    ?: throw StaleOwnershipException(membership)
                java.util.Map.copyOf(GroupProgress.renewBootstrap(connection, membership, owned))
            }
        } catch (error: StaleOwnershipException) {
            resetPolling()
            throw OwnershipLostException("Bootstrap membership expired; create a new consumer.", error)
        } catch (error: Throwable) {
            operationalFailure(error)
            throw error
        }
    }

    private fun readBatch(connection: Connection, limits: ReadLimits): ConsumerBatch {
        val current = ConsumerGroups.lockAssignments(connection, membership)
        if (current == null) {
            val lost = OwnershipLostException("Consumer membership expired; create a new consumer.")
            rememberFailure(lost)
            lifecycle.cancel()
            throw lost
        }
        if (current.isEmpty()) {
            resetPolling()
            return ConsumerBatch(emptyList(), origin, emptyMap())
        }
        if (current != assigned) {
            val positions = GroupProgress.initialize(connection, membership, current)
            resetPolling()
            assigned = current
            val bootstrap = if (bootstrapMode == BootstrapMode.CONTINUE) emptyMap() else GroupProgress.bootstrapProgress(connection, definition.id)
            val targets = bootstrap.filter { (partition, status) -> partition in current && !status.complete }.mapValues { it.value.targetOffset }
            poller = PartitionPoller(dataSource, topic, positions, targets, if (targets.isEmpty()) null else definition.id)
        } else if (checkNotNull(poller).hasPendingBootstrap) {
            GroupProgress.validateBootstrap(connection, definition.id, current.keys)
        }
        // The group fence and every partition read share this short transaction; no wait occurs here.
        val result = checkNotNull(poller).poll(connection, limits)
        val delivered = result.records.mapTo(HashSet()) { it.partition }.apply { addAll(result.bootstrapCompletions) }
        val commits = delivered.associateWith { partition ->
            OffsetCommit(current.getValue(partition), result.nextOffsets.getValue(partition))
        }
        return ConsumerBatch(result.records, origin, commits, result.bootstrapCompletions, result.bytes)
    }

    private fun validateTopic(connection: Connection) {
        connection.prepareStatement("""
            SELECT 1 FROM jpgmq.topics WHERE id = ? AND name = ? AND partition_count = ?
                AND compacted = ? AND retention_millis IS NOT DISTINCT FROM ?
                AND compaction_lag_millis = ? AND tombstone_retention_millis IS NOT DISTINCT FROM ?
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setString(2, topic.config.name)
            statement.setInt(3, topic.config.partitionCount)
            statement.setBoolean(4, topic.config.compacted)
            val retention = topic.config.retention?.toMillis()
            if (retention == null) statement.setNull(5, java.sql.Types.BIGINT) else statement.setLong(5, retention)
            statement.setLong(6, topic.config.compactionLag.toMillis())
            statement.setObject(7, topic.config.tombstoneRetention?.toMillis(), java.sql.Types.BIGINT)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Topic ${topic.id} is absent or its definition does not match this database." }
            }
        }
    }

    private fun acknowledge(batch: ConsumerBatch) {
        batch.committed = true
        if (pending === batch) {
            poller?.acknowledgeBootstrap(batch.bootstrapCompletions)
            pending = null
            processingStarted = null
        }
    }

    private inline fun <T> foreground(block: () -> T): T {
        check(operation.tryLock()) { "Concurrent poll/commit calls on one consumer are not supported." }
        try {
            ensureRunning()
            checkProcessingDeadline()
            return block()
        } finally { operation.unlock() }
    }

    private fun ensureRunning() {
        check(!closed.get()) { "Consumer is closed." }
        failed.get()?.let { throw ConsumerFailedException(it) }
        lifecycle.ensureActive()
        if (Thread.currentThread().isInterrupted) throw InterruptedException("Consumer operation interrupted.")
    }

    // Called under the foreground lock: acknowledgement cannot race an old timer observation.
    private fun checkProcessingDeadline() {
        processingStarted?.let { started ->
            if (System.nanoTime() - started >= processingTimeoutNanos) {
                val error = ProcessingTimeoutException(processingTimeout)
                rememberFailure(error)
                lifecycle.cancel()
                wakeup.release()
                throw ConsumerFailedException(error)
            }
        }
    }

    private fun operationalFailure(error: Throwable) {
        if (error is InterruptedException || error is CancellationException || error is OwnershipLostException) return
        if (error is Exception && !closed.get() && lifecycle.isActive) {
            rememberFailure(error)
            lifecycle.cancel()
            wakeup.release()
        }
    }

    private fun rememberFailure(error: Throwable) {
        if (!failed.compareAndSet(null, error)) {
            val original = failed.get()
            if (original !== error) original?.addSuppressed(error)
        }
    }

    private fun resetPolling() {
        idle = false
        processingStarted = null
        poller?.close()
        poller = null
        assigned = emptyMap()
    }

    private fun verifiedEmpty(): Boolean = dataSource.connection.useBorrowed { connection ->
        connections.add(connection)
        try {
            ensureRunning()
            require(connection.autoCommit) { "Consumer requires clean independent auto-commit connections." }
            connection.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
            EmptyPoll.verified(connection, membership, assigned, poller?.positions ?: emptyMap())
        } finally { connections.remove(connection) }
    }

    private fun <T> transaction(committing: Boolean = false, cleanup: Boolean = false, action: (Connection) -> T): T {
        var outcome = ConsumerCommitOutcome.NOT_COMMITTED
        var connection: Connection? = null
        var failure: Throwable? = null
        try {
            val borrowed = dataSource.connection
            connection = borrowed
            // Graceful leave is non-cancellable cleanup, bounded by its own timeout.
            if (!cleanup) connections.add(borrowed)
            if (!cleanup) ensureRunning()
            require(borrowed.autoCommit) { "Consumer requires clean independent auto-commit connections." }
            borrowed.autoCommit = false
            // Bounds blocked coordination and best-effort leave, including cancellation during JDBC I/O.
            borrowed.createStatement().use { statement ->
                statement.execute("""
                    SELECT set_config('statement_timeout', CASE
                        WHEN current_setting('statement_timeout')::interval = interval '0'
                          OR current_setting('statement_timeout')::interval > interval '5 seconds'
                        THEN '5s' ELSE current_setting('statement_timeout') END, true)
                """.trimIndent())
            }
            val result = action(borrowed)
            if (committing) checkProcessingDeadline()
            if (!cleanup) ensureRunning()
            outcome = ConsumerCommitOutcome.UNKNOWN
            try { borrowed.commit() } catch (error: SQLException) {
                val state = error.sqlState.orEmpty()
                if (state.startsWith("23") || (state.startsWith("40") && state != "40003")) outcome = ConsumerCommitOutcome.NOT_COMMITTED
                throw error
            }
            outcome = ConsumerCommitOutcome.COMMITTED
            return result
        } catch (error: Throwable) {
            try { connection?.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            val reported = if (committing && (error is SQLException || (error is Exception && outcome == ConsumerCommitOutcome.UNKNOWN))) {
                ConsumerCommitException(outcome, error)
            } else error
            failure = reported
            throw reported
        } finally {
            connection?.let { borrowed ->
                try { borrowed.closeBorrowed() } catch (close: Exception) {
                    val original = failure
                    if (original != null) original.addSuppressed(close)
                    else if (committing) throw ConsumerCommitException(outcome, close)
                    else throw close
                } finally { connections.remove(borrowed) }
            }
        }
    }

    private fun abortConnections() {
        connections.forEach { connection ->
            try { connection.abort { command -> command.run() } }
            catch (error: Exception) {
                if (!runCatching { connection.isClosed }.getOrDefault(false)) {
                    rememberFailure(error)
                    try { connection.closeBorrowed() } catch (close: Exception) { error.addSuppressed(close) }
                }
            }
        }
    }

    override fun close() {
        if (!closed.compareAndSet(false, true)) return
        wakeup.release()
        // Send query cancellation before abort closes the socket and loses its cancel key.
        try { poller?.close() } catch (error: Exception) { rememberFailure(error) }
        lifecycle.cancel()
        abortConnections()
        operation.lock()
        try { pending = null; resetPolling() } finally { operation.unlock() }
        runBlocking { maintenance.join() }
        failed.get()?.let { throw ConsumerFailedException(it) }
    }
}

private enum class BootstrapMode { CONTINUE, START, RESUME }
