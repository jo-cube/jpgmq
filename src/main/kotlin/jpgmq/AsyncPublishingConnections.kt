package jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource

// One worker owns at most one borrowed connection. Cancellation affects only its
// statement/connection, never the DataSource or another producer's transaction.
internal class AsyncPublishingConnections(
    private val delegate: DataSource,
    private val aborted: AtomicReference<Throwable?>,
) : DataSource by delegate {
    private val connection = AtomicReference<Connection?>()
    private val statement = AtomicReference<PreparedStatement?>()
    private val direct = Executor { it.run() }

    override fun getConnection(): Connection {
        checkNotAborted()
        val raw = try { delegate.connection } catch (error: Exception) {
            if (error is SQLException) throw error
            throw SQLException("Could not borrow an asynchronous publishing connection.", "08001", error)
        }
        connection.set(raw)
        try { checkNotAborted() } catch (error: Throwable) {
            try { closeBorrowed(raw) } catch (close: Throwable) { error.addSuppressed(close) }
            connection.compareAndSet(raw, null)
            throw error
        }
        return object : Connection by raw {
            override fun prepareStatement(sql: String): PreparedStatement {
                checkNotAborted()
                val prepared = raw.prepareStatement(sql)
                statement.set(prepared)
                try { checkNotAborted() } catch (error: Throwable) {
                    try { prepared.close() } catch (close: Throwable) { error.addSuppressed(close) }
                    statement.compareAndSet(prepared, null)
                    throw error
                }
                return object : PreparedStatement by prepared {
                    override fun close() {
                        try { prepared.close() } finally { statement.compareAndSet(prepared, null) }
                    }
                }
            }
            override fun close() {
                try { closeBorrowed(raw) } finally { connection.compareAndSet(raw, null) }
            }
        }
    }

    fun abort() {
        runCatching { statement.get()?.cancel() }
        connection.get()?.let { raw ->
            try { raw.abort(direct) } catch (_: Exception) { runCatching { closeBorrowed(raw) } }
        }
    }

    private fun closeBorrowed(raw: Connection) {
        try { raw.close() } catch (error: Throwable) {
            if (!runCatching { raw.isClosed }.getOrDefault(false)) {
                try { raw.abort(direct) } catch (abort: Throwable) { error.addSuppressed(abort) }
                try { raw.close() } catch (close: Throwable) { if (close !== error) error.addSuppressed(close) }
            }
            throw error
        }
    }

    private fun checkNotAborted() {
        aborted.get()?.let { throw SQLException("Asynchronous publishing was aborted before this operation.", "57014", it) }
    }
}
