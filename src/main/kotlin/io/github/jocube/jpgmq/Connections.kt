package io.github.jocube.jpgmq

import java.sql.Connection

// A failed close may leave the connection borrowed. Discard the session and retry
// release without replacing the original error or its transaction outcome.
@JvmSynthetic
internal fun Connection.closeBorrowed() {
    try { close() } catch (error: Throwable) {
        if (!runCatching { isClosed }.getOrDefault(false)) {
            try { abort { it.run() } } catch (abort: Throwable) { if (abort !== error) error.addSuppressed(abort) }
            try { close() } catch (close: Throwable) { if (close !== error) error.addSuppressed(close) }
        }
        throw error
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
