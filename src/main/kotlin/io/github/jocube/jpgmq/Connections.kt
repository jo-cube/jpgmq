package io.github.jocube.jpgmq

import org.slf4j.LoggerFactory
import java.sql.Connection

// Even a failed close can hand the session to another borrower. Only repeat logical release.
@JvmSynthetic
internal fun Connection.closeBorrowed(cancelled: Boolean = false) {
    try { close() } catch (error: Throwable) {
        try { close() } catch (retry: Throwable) {
            if (retry !== error) error.addSuppressed(retry)
            if (cancelled) runCatching {
                LoggerFactory.getLogger(ConnectionLoans::class.java).warn("Could not release a cancelled connection after two attempts.", error)
            }
        }
        if (!cancelled) throw error
    }
}

@JvmSynthetic
internal inline fun <T> Connection.useBorrowed(action: (Connection) -> T): T {
    var failure: Throwable? = null
    try { return action(this) }
    catch (error: Throwable) { failure = error; throw error }
    finally {
        try { closeBorrowed() } catch (close: Throwable) {
            if (failure == null) throw close
            if (close !== failure) failure.addSuppressed(close)
        }
    }
}

internal inline fun <T> javax.sql.DataSource.borrow(action: (Connection) -> T): T =
    connection.useBorrowed { c ->
        require(c.autoCommit && !c.isReadOnly) { "Use a writable pool with autoCommit=true." }
        action(c)
    }

internal inline fun <T> javax.sql.DataSource.transaction(action: (Connection) -> T): T = borrow { c ->
    c.autoCommit = false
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
        runCatching { c.autoCommit = true }.onFailure { error.addSuppressed(it) }
        throw error
    }
    c.autoCommit = true
    result
}
