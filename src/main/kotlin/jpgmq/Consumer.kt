package jpgmq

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
public class Consumer(
    private val dataSource: DataSource,
    private val topic: Topic,
    group: GroupConfig,
    scope: CoroutineScope? = null,
) : AutoCloseable {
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

    public val memberId: UUID get() = membership.id
    public val failure: Throwable? get() = failed.get()

    init {
        lifecycle.ensureActive()
        var registration: Pair<ConsumerGroup, GroupMember>? = null
        try {
            val joined = transaction { connection ->
                validateTopic(connection)
                val created = ConsumerGroups.create(connection, topic, group)
                (created to ConsumerGroups.join(connection, created)).also { registration = it }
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
                while (isActive) {
                    delay(maxOf(1, group.lease.toMillis() / 3))
                    runInterruptible(Dispatchers.IO) {
                        transaction { connection ->
                            if (ConsumerGroups.heartbeat(connection, membership) == null) {
                                throw OwnershipLostException("Consumer membership expired; create a new consumer.")
                            }
                        }
                        transaction { ConsumerGroups.reconcile(it, definition) }
                    }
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
    ): ConsumerBatch = foreground {
        val limits = ReadLimits(maxRecords, maxBytes)
        require(!wait.isNegative) { "Wait must not be negative." }
        val waitNanos = wait.toNanos()
        check(pending == null) { "Commit the outstanding batch before polling again, or close to replay it later." }
        val started = System.nanoTime()
        while (true) {
            ensureRunning()
            val batch = try {
                transaction { connection -> readBatch(connection, limits) }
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
            } catch (error: Throwable) {
                resetPolling()
                operationalFailure(error)
                throw error
            }
            if (batch.records.isNotEmpty()) {
                pending = batch
                return@foreground batch
            }
            val remaining = waitNanos - (System.nanoTime() - started)
            if (remaining <= 0) return@foreground batch
            wakeup.tryAcquire(minOf(remaining, TimeUnit.MILLISECONDS.toNanos(100)), TimeUnit.NANOSECONDS)
        }
        @Suppress("UNREACHABLE_CODE")
        error("Unreachable")
    }

    public fun commit(batch: ConsumerBatch): Unit = foreground {
        require(batch.origin === origin) { "Batch belongs to a different consumer." }
        if (batch.records.isEmpty()) return@foreground
        check(batch.committed || pending === batch) { "Batch is no longer outstanding." }
        try {
            transaction(committing = true) { connection ->
                if (batch.committed) {
                    GroupProgress.initialize(connection, membership, batch.commits.mapValues { it.value.generation })
                } else {
                    GroupProgress.commit(connection, membership, batch.commits)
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
        } catch (error: Throwable) {
            if (error is ConsumerCommitException && error.outcome == ConsumerCommitOutcome.COMMITTED) acknowledge(batch)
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
            poller = PartitionPoller(dataSource, topic, positions)
        }
        // The group fence and every partition read share this short transaction; no wait occurs here.
        val result = checkNotNull(poller).poll(connection, limits)
        val delivered = result.records.mapTo(HashSet()) { it.partition }
        val commits = delivered.associateWith { partition ->
            OffsetCommit(current.getValue(partition), result.nextOffsets.getValue(partition))
        }
        return ConsumerBatch(result.records, origin, commits)
    }

    private fun validateTopic(connection: Connection) {
        connection.prepareStatement("""
            SELECT 1 FROM jpgmq.topics WHERE id = ? AND name = ? AND partition_count = ?
                AND compacted = ? AND retention_millis IS NOT DISTINCT FROM ?
        """.trimIndent()).use { statement ->
            statement.setLong(1, topic.id)
            statement.setString(2, topic.config.name)
            statement.setInt(3, topic.config.partitionCount)
            statement.setBoolean(4, topic.config.compacted)
            val retention = topic.config.retention?.toMillis()
            if (retention == null) statement.setNull(5, java.sql.Types.BIGINT) else statement.setLong(5, retention)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Topic ${topic.id} is absent or its definition does not match this database." }
            }
        }
    }

    private fun acknowledge(batch: ConsumerBatch) {
        batch.committed = true
        if (pending === batch) pending = null
    }

    private inline fun <T> foreground(block: () -> T): T {
        check(operation.tryLock()) { "Concurrent poll/commit calls on one consumer are not supported." }
        try {
            ensureRunning()
            return block()
        } finally { operation.unlock() }
    }

    private fun ensureRunning() {
        check(!closed.get()) { "Consumer is closed." }
        failed.get()?.let { throw ConsumerFailedException(it) }
        lifecycle.ensureActive()
        if (Thread.currentThread().isInterrupted) throw InterruptedException("Consumer operation interrupted.")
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
        poller?.close()
        poller = null
        assigned = emptyMap()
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
                try { borrowed.close() } catch (close: Exception) {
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
                    try { connection.close() } catch (close: Exception) { error.addSuppressed(close) }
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
