package io.github.jocube.jpgmq

import org.postgresql.jdbc.PgStatement
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.Statement
import java.time.Duration
import javax.sql.DataSource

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

internal val DEFAULT_REQUEST_TIMEOUT: Duration = Duration.ofSeconds(30)

internal fun Duration.requestMillis(): Int {
    require(this > Duration.ZERO && this <= Duration.ofMillis(Int.MAX_VALUE.toLong()) && nano % 1_000_000 == 0) {
        "requestTimeout must fit in positive whole milliseconds in a JDBC Int."
    }
    return toMillis().toInt()
}

// The driver owns cancellation for the duration of execute, including a race
// with a successful reply. The socket also covers COMMIT and ROLLBACK.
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
    private val limit = minOf(original.takeIf { it > 0 } ?: Int.MAX_VALUE, millis.coerceAtMost(Int.MAX_VALUE - 1000) + 1000)
    private val cancelAfter = minOf(millis, limit - minOf(1000, limit / 4)).toLong()
    private var releasing = false

    init {
        if (limit != original) raw.setNetworkTimeout(Runnable::run, limit)
    }

    override fun createStatement(): Statement = timed(raw.createStatement())
    override fun prepareStatement(sql: String): PreparedStatement = timed(raw.prepareStatement(sql))

    private fun <S : Statement> timed(statement: S): S = try {
        // JDBC setQueryTimeout takes whole seconds. Keep the pool wrapper for execution.
        val pg = statement.unwrap(PgStatement::class.java)
        val existing = pg.queryTimeoutMs
        if (existing == 0L || existing > cancelAfter) pg.queryTimeoutMs = cancelAfter
        statement
    } catch (failure: Throwable) {
        statement.use { throw failure }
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
    val auto = c.autoCommit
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
    result
}
