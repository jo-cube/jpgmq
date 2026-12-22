package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.Statement
import java.util.concurrent.Executor
import javax.sql.DataSource

// Restore session/JDBC settings on ordinary return and fence each new transaction.
internal class MaintenanceConnections(
    private val source: DataSource,
    private val isRunning: () -> Boolean,
) {
    private val loans = ConnectionLoans(source, ::checkRunning)
    private val direct = Executor { it.run() }

    fun source(claim: MaintenanceClaim? = null, cleanup: Boolean = false): DataSource = object : DataSource by source {
        override fun getConnection(): Connection {
            val loan = loans.borrow(cleanup)
            var network: Int? = null
            var timeout: String? = null
            var isolation: Int? = null
            try {
                require(loan.autoCommit) { "Maintenance requires clean independent auto-commit connections." }
                network = loan.networkTimeout
                isolation = loan.transactionIsolation
                loan.setNetworkTimeout(direct, if (network == 0) 15000 else minOf(network, 15000))
                timeout = loan.createStatement().use { it.executeQuery("SHOW statement_timeout").use { rows -> check(rows.next()); rows.getString(1) } }
                loan.createStatement().use { it.execute("""
                    SELECT set_config('statement_timeout',CASE WHEN current_setting('statement_timeout')::interval=interval '0'
                        OR current_setting('statement_timeout')::interval>interval '5 seconds' THEN '5s'
                        ELSE current_setting('statement_timeout') END,false)
                """.trimIndent()) }
                loan.transactionIsolation = Connection.TRANSACTION_READ_COMMITTED
                return Borrowed(loan, network, timeout, isolation, claim)
            } catch (error: Throwable) {
                try { loan.close { restore(it, network, timeout, isolation) } }
                catch (close: Throwable) { error.addSuppressed(close) }
                throw error
            }
        }
    }

    fun abort() = loans.abort()

    private fun checkRunning() {
        check(isRunning()) { "Maintenance is stopped." }
        if (Thread.currentThread().isInterrupted) throw InterruptedException("Maintenance interrupted.")
    }

    private fun restore(raw: Connection, network: Int?, timeout: String?, isolation: Int?) {
        if (raw.isClosed) return
        if (timeout != null) raw.prepareStatement("SELECT set_config('statement_timeout',?,false)").use { statement ->
            statement.setString(1, timeout)
            statement.execute()
        }
        if (isolation != null && raw.transactionIsolation != isolation) raw.transactionIsolation = isolation
        if (network != null) raw.setNetworkTimeout(direct, network)
    }

    private inner class Borrowed(
        private val loan: ConnectionLoans.Loan,
        private val network: Int,
        private val timeout: String,
        private val isolation: Int,
        private val claim: MaintenanceClaim?,
    ) : Connection by loan {
        private var fenced = false

        private fun beforeStatement() {
            if (claim != null) {
                if (loan.autoCommit) MaintenanceClaims.validate(loan, claim)
                else if (!fenced) {
                    MaintenanceClaims.fence(loan, claim)
                    fenced = true
                }
            }
        }

        override fun prepareStatement(sql: String): PreparedStatement {
            beforeStatement()
            return loan.prepareStatement(sql)
        }

        override fun createStatement(): Statement {
            beforeStatement()
            return loan.createStatement()
        }

        override fun commit() { try { loan.commit() } finally { fenced = false } }
        override fun rollback() { try { loan.rollback() } finally { fenced = false } }

        override fun close() = loan.close { raw ->
            if (!raw.isClosed && !raw.autoCommit) {
                raw.rollback()
                raw.autoCommit = true
            }
            restore(raw, network, timeout, isolation)
        }
    }
}
