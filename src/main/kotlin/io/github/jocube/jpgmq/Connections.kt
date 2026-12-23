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
