package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.Statement
import java.util.concurrent.Executor
import java.util.concurrent.locks.ReentrantLock
import javax.sql.DataSource
import kotlin.concurrent.withLock

// One registry per handle. The handle publishes its stop before abort(), so either
// the snapshot includes a new loan or its post-registration check observes the stop.
internal class ConnectionLoans(
    private val source: DataSource,
    private val checkRunning: () -> Unit,
) : DataSource by source {
    private val lock = ReentrantLock()
    private val drained = lock.newCondition()
    private val active = mutableSetOf<Loan>()

    override fun getConnection(): Loan = borrow(cleanup = false)

    fun borrow(cleanup: Boolean): Loan {
        if (!cleanup) checkRunning()
        val loan = Loan(source.connection, cleanup)
        lock.withLock { active.add(loan) }
        try {
            if (!cleanup) checkRunning()
            return loan
        } catch (error: Throwable) {
            try { loan.close() } catch (close: Throwable) { error.addSuppressed(close) }
            throw error
        }
    }

    fun abort(onFailure: (Exception) -> Unit = {}) {
        val snapshot = lock.withLock { active.toList() }
        for (loan in snapshot) loan.cancel(onFailure)
    }

    private enum class Cancellation { NONE, RUNNING, ABORTED, FAILED }

    inner class Loan(private val raw: Connection, private val cleanup: Boolean) : Connection by raw {
        private var cancellation = Cancellation.NONE
        private val statements = ArrayList<Statement>(1)

        fun cancel(onFailure: (Exception) -> Unit) {
            // Recheck membership under the same lock as return. One admission
            // covers statement cancellation and abort, even for concurrent stops.
            val pending = lock.withLock {
                if (cleanup || this !in active || cancellation != Cancellation.NONE) return
                cancellation = Cancellation.RUNNING
                statements.toList()
            }
            var result = Cancellation.FAILED
            try {
                for (statement in pending) runCatching { statement.cancel() }
                raw.abort(direct)
                result = Cancellation.ABORTED
            } catch (error: Exception) {
                if (runCatching { raw.isClosed }.getOrDefault(false)) result = Cancellation.ABORTED
                else onFailure(error)
            } finally {
                lock.withLock {
                    cancellation = result
                    drained.signalAll()
                }
            }
        }

        override fun prepareStatement(sql: String): PreparedStatement {
            if (cleanup) return raw.prepareStatement(sql)
            checkRunning()
            val statement = raw.prepareStatement(sql)
            track(statement)
            return object : PreparedStatement by statement {
                override fun close() = release(statement)
            }
        }

        override fun createStatement(): Statement {
            if (cleanup) return raw.createStatement()
            checkRunning()
            val statement = raw.createStatement()
            track(statement)
            return object : Statement by statement {
                override fun close() = release(statement)
            }
        }

        private fun track(statement: Statement) {
            lock.withLock { statements.add(statement) }
            try { checkRunning() } catch (error: Throwable) {
                try { release(statement) } catch (close: Throwable) { error.addSuppressed(close) }
                throw error
            }
        }

        private fun release(statement: Statement) {
            lock.withLock { statements.removeIf { it === statement } }
            statement.close()
        }

        override fun isClosed(): Boolean = lock.withLock { this !in active } || raw.isClosed

        override fun close() = close {}

        fun close(restore: (Connection) -> Unit) {
            val state = lock.withLock {
                if (!active.remove(this)) return
                while (cancellation == Cancellation.RUNNING) drained.awaitUninterruptibly()
                cancellation
            }
            if (state != Cancellation.NONE) {
                if (state == Cancellation.FAILED) retryAbort()
                // Hikari can report 08003 while evicting an aborted connection.
                // Retry only release, never another abort after starting close.
                try { raw.close() } catch (_: Exception) {
                    if (!runCatching { raw.isClosed }.getOrDefault(false)) runCatching { raw.close() }
                }
                return
            }
            raw.useBorrowed { connection ->
                try { restore(connection) } catch (error: Throwable) {
                    try { connection.abort(direct) } catch (abort: Throwable) { error.addSuppressed(abort) }
                    throw error
                }
            }
        }

        private fun retryAbort() {
            try {
                raw.abort(direct)
            } catch (_: Exception) {
                // A wrapper can reject abort consistently. While still the sole
                // owner, close the underlying session before releasing the proxy.
                try {
                    val delegate = raw.unwrap(Connection::class.java)
                    if (delegate !== raw) delegate.close()
                } catch (_: Exception) {
                    // Some drivers expose only the loan itself.
                }
            }
        }
    }

    private companion object {
        val direct = Executor { it.run() }
    }
}
