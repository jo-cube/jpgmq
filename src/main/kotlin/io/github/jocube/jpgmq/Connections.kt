package io.github.jocube.jpgmq

import org.postgresql.jdbc.PgConnection
import org.postgresql.util.PSQLException
import org.slf4j.LoggerFactory
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.SQLTimeoutException
import java.sql.Statement
import java.time.Duration
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

internal inline fun closeWithDefaultTimeout(close: (Duration) -> Unit) {
    try { close(Duration.ofSeconds(30)) } catch (error: InterruptedException) {
        Thread.currentThread().interrupt()
        throw TimeoutException("Interrupted while closing. Clear the interrupt before calling close again.").initCause(error)
    }
}

// Even a failed close can hand the session to another borrower. Only repeat logical release.
@JvmSynthetic
internal fun Connection.closeBorrowed() {
    try { close() } catch (error: Throwable) {
        try { close() } catch (retry: Throwable) {
            if (retry !== error) error.addSuppressed(retry)
        }
        throw error
    }
}

@JvmSynthetic
internal inline fun <T> Connection.useBorrowed(action: (Connection) -> T): T =
    withCleanup({ closeBorrowed() }) { action(this) }

internal inline fun <T> withCleanup(cleanup: () -> Unit, action: () -> T): T {
    var failure: Throwable? = null
    try { return action() }
    catch (error: Throwable) { failure = error; throw error }
    finally {
        try { cleanup() } catch (close: Throwable) {
            if (failure == null) throw close
            if (close !== failure) failure.addSuppressed(close)
        }
    }
}

// PostgreSQL detail, hints and context can quote a row or the statement.
internal fun Throwable.diagnostic(): String {
    val server = (this as? PSQLException ?: cause as? PSQLException)?.serverErrorMessage
    val reason = (if (this is SQLTimeoutException) null else server?.message) ?: message ?: javaClass.simpleName
    val state = (this as? SQLException)?.sqlState ?: server?.sqlState
    return if (state == null) reason else "$reason (SQLSTATE $state)"
}

internal fun warning(source: Class<*>, message: String, error: Throwable? = null, warn: ((String) -> Unit)? = null) {
    runCatching {
        val logger = LoggerFactory.getLogger(source)
        val line = if (error == null) message else "${error.diagnostic()} — $message"
        val summary = line.lineSequence().joinToString(" ")
        if (warn == null) logger.warn(summary) else warn(summary)
        if (error != null) logger.debug(message, error)
    }
}

internal val DEFAULT_REQUEST_TIMEOUT: Duration = Duration.ofSeconds(30)

internal fun Duration.requestMillis(): Int {
    require(this > Duration.ZERO && this <= Duration.ofMillis(Int.MAX_VALUE.toLong()) && nano % 1_000_000 == 0) {
        "requestTimeout must fit in positive whole milliseconds in a JDBC Int."
    }
    return toMillis().toInt()
}

// Leave room for a TCP retransmission and the cancel round trip.
// The socket also covers COMMIT and ROLLBACK.
private const val CANCEL_GRACE_MS = 3000

internal class TimedSource(private val pool: DataSource, timeout: Duration) : DataSource by pool {
    private val millis = timeout.requestMillis()

    override fun getConnection(): Connection = timed(pool.connection)
    override fun getConnection(username: String, password: String): Connection = timed(pool.getConnection(username, password))

    private fun timed(c: Connection): Connection = try {
        TimedConnection(c, millis)
    } catch (failure: Throwable) {
        runCatching { c.closeBorrowed() }.onFailure { failure.addSuppressed(it) }
        throw failure
    }
}

private class TimedConnection(private val raw: Connection, millis: Int) : Connection by raw {
    private val original = raw.networkTimeout
    private val limit = minOf(
        original.takeIf { it > 0 } ?: Int.MAX_VALUE,
        millis.coerceAtMost(Int.MAX_VALUE - CANCEL_GRACE_MS) + CANCEL_GRACE_MS,
    )
    private val cancelAfter = minOf(millis, limit - minOf(CANCEL_GRACE_MS, limit / 4)).toLong()
    private var releasing = false

    init {
        if (limit != original) raw.setNetworkTimeout(Runnable::run, limit)
    }

    override fun createStatement(): Statement {
        val s = raw.createStatement()
        return object : Statement by s {
            override fun execute(sql: String) = s.timed(cancelAfter) { s.execute(sql) }
            override fun executeQuery(sql: String) = s.timed(cancelAfter) { s.executeQuery(sql) }
            override fun executeUpdate(sql: String) = s.timed(cancelAfter) { s.executeUpdate(sql) }
        }
    }

    override fun prepareStatement(sql: String): PreparedStatement {
        val s = prepare(sql)
        return object : PreparedStatement by s {
            override fun execute() = s.timed(cancelAfter) { s.execute() }
            override fun executeQuery() = s.timed(cancelAfter) { s.executeQuery() }
            override fun executeUpdate() = s.timed(cancelAfter) { s.executeUpdate() }
        }
    }

    private fun prepare(sql: String): PreparedStatement {
        if (!sql.startsWith(INDEXED_PLAN) || !raw.isWrapperFor(PgConnection::class.java)) return raw.prepareStatement(sql)
        val pg = raw.unwrap(PgConnection::class.java)
        if (pg.prepareThreshold != -1) return raw.prepareStatement(sql)

        // With -1, pgJDBC describes both commands up front and binds the second
        // result's formats to the first. The statement copies both flags at creation.
        val forced = pg.forceBinary
        try {
            pg.prepareThreshold = 1
            pg.forceBinary = false
            return raw.prepareStatement(sql)
        } finally {
            pg.forceBinary = forced
            pg.prepareThreshold = -1
        }
    }

    fun application(action: (Connection) -> Unit) {
        if (limit == original) return action(raw)
        raw.setNetworkTimeout(Runnable::run, original)
        withCleanup({ raw.setNetworkTimeout(Runnable::run, limit) }) { action(raw) }
    }

    override fun close() {
        if (releasing) return raw.close()
        releasing = true
        withCleanup({ raw.close() }) {
            if (limit != original) raw.setNetworkTimeout(Runnable::run, original)
        }
    }
}

// pgJDBC sends both commands before Sync. The settings in INDEXED_PLAN
// must run before planning the second statement and expire with its transaction.
internal fun PreparedStatement.indexedQuery(autoCommitWrite: Boolean = false): ResultSet {
    // A server cancellation of either command rejects the whole write.
    // After execute returns, even a 57014 while reading the reply needs a fence.
    val first = try { execute() } catch (error: SQLException) {
        if (autoCommitWrite && error.sqlState == "57014") throw CommitException(WriteOutcome.NOT_COMMITTED, error)
        throw error
    }
    if (!first || !moreResults) throw SQLException("Missing result after planner settings.")
    return resultSet
}

// Each cancel can block on its own connection. Never serialize them across loans.
private inline fun <T> Statement.timed(millis: Long, execute: () -> T): T {
    val deadline = System.nanoTime() + millis * 1_000_000
    val cancelling = AtomicBoolean()
    val guard = Thread.startVirtualThread {
        try {
            NANOSECONDS.sleep(deadline - System.nanoTime())
        } catch (_: InterruptedException) {
            return@startVirtualThread
        }
        synchronized(cancelling) {
            if (!Thread.interrupted()) {
                cancelling.set(true)
                try { cancel() } catch (_: SQLException) { /* The socket limit still applies. */ }
            }
        }
    }
    try {
        return execute()
    } catch (e: SQLException) {
        if (e.sqlState != "57014" || !cancelling.get()) throw e
        throw SQLTimeoutException("Timed out after $millis ms (requestTimeout).", e.sqlState, e)
    } finally {
        // Disarm before cancel can start or wait for it to finish. The pool
        // may give the same statement object to another borrower immediately.
        synchronized(cancelling) { guard.interrupt() }
    }
}

internal fun Connection.application(action: (Connection) -> Unit) {
    (this as TimedConnection).application(action)
}

internal inline fun <T> DataSource.borrow(action: (Connection) -> T): T =
    connection.useBorrowed { c ->
        require(!c.isReadOnly) { "Use a writable pool." }
        val auto = c.autoCommit
        if (!auto) c.autoCommit = true
        withCleanup({ if (!auto) c.autoCommit = false }) { action(c) }
    }

internal inline fun <T> DataSource.transaction(action: (Connection) -> T): T = connection.useBorrowed { c ->
    require(!c.isReadOnly) { "Use a writable pool." }
    inTransaction(c, c.autoCommit, action)
}

internal inline fun <T> inTransaction(c: Connection, auto: Boolean, action: (Connection) -> T): T {
    if (auto) c.autoCommit = false
    val result = try {
        action(c).also { c.commit() }
    } catch (error: Throwable) {
        try {
            c.rollback()
        } catch (rollback: Throwable) {
            // Never restore auto-commit on a transaction whose rollback failed.
            error.addSuppressed(rollback)
            runCatching { c.abort(Runnable::run) }.onFailure { error.addSuppressed(it) }
            throw error
        }
        if (auto) runCatching { c.autoCommit = true }.onFailure { error.addSuppressed(it) }
        throw error
    }
    if (auto) c.autoCommit = true
    return result
}
