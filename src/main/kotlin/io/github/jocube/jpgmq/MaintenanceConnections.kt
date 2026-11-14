package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.Statement
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.Executor
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

// Only maintenance borrows through this source. Restore session/JDBC settings before
// returning pooled connections, and fence each NEW transaction, including after commit.
internal class MaintenanceConnections(
    private val source: DataSource,
    private val stopped: AtomicBoolean,
) {
    private val active=ConcurrentHashMap.newKeySet<Connection>()
    private val statements=ConcurrentHashMap.newKeySet<Statement>()
    private val direct=Executor { it.run() }

    fun source(claim: MaintenanceClaim?=null, cleanup: Boolean=false): DataSource = object : DataSource by source {
        override fun getConnection(): Connection {
            if(!cleanup)checkRunning()
            val raw=source.connection
            if(!cleanup)active.add(raw)
            var network: Int?=null
            var timeout: String?=null
            var isolation: Int?=null
            try {
                if(!cleanup)checkRunning()
                require(raw.autoCommit) { "Maintenance requires clean independent auto-commit connections." }
                network=raw.networkTimeout
                isolation=raw.transactionIsolation
                raw.setNetworkTimeout(direct,if(network==0)15000 else minOf(network,15000))
                timeout=raw.createStatement().use { it.executeQuery("SHOW statement_timeout").use { rows -> check(rows.next()); rows.getString(1) } }
                raw.createStatement().use { it.execute("""
                    SELECT set_config('statement_timeout',CASE WHEN current_setting('statement_timeout')::interval=interval '0'
                        OR current_setting('statement_timeout')::interval>interval '5 seconds' THEN '5s'
                        ELSE current_setting('statement_timeout') END,false)
                """.trimIndent()) }
                raw.transactionIsolation=Connection.TRANSACTION_READ_COMMITTED
                return Borrowed(raw,network,timeout,isolation,claim,cleanup)
            } catch(error: Throwable) {
                try {
                    if(!raw.isClosed && timeout!=null)raw.prepareStatement("SELECT set_config('statement_timeout',?,false)").use { statement ->
                        statement.setString(1,timeout); statement.execute()
                    }
                    if(!raw.isClosed && isolation!=null && raw.transactionIsolation!=isolation)raw.transactionIsolation=isolation
                    if(!raw.isClosed && network!=null)raw.setNetworkTimeout(direct,network)
                } catch(restore: Throwable) {
                    error.addSuppressed(restore)
                    try { raw.abort(direct) } catch(abort: Throwable) { error.addSuppressed(abort) }
                }
                try { raw.closeBorrowed() } catch(close: Throwable) { error.addSuppressed(close) }
                active.remove(raw); throw error
            }
        }
    }

    fun abort() {
        statements.forEach { runCatching { it.cancel() } }
        active.forEach { connection ->
        try { connection.abort(direct) } catch(_: Exception) { runCatching { connection.closeBorrowed() } }
        }
    }

    private fun checkRunning() {
        check(!stopped.get()) { "Maintenance is stopped." }
        if(Thread.currentThread().isInterrupted)throw InterruptedException("Maintenance interrupted.")
    }

    private inner class Borrowed(
        private val raw: Connection,
        private val network: Int,
        private val timeout: String,
        private val isolation: Int,
        private val claim: MaintenanceClaim?,
        private val cleanup: Boolean,
    ) : Connection by raw {
        private var fenced=false
        private var closed=false
        private val coordination=object : Connection by raw {
            override fun prepareStatement(sql: String): PreparedStatement = tracked(raw.prepareStatement(sql))
            override fun createStatement(): Statement = tracked(raw.createStatement())
        }

        private fun tracked(statement: PreparedStatement): PreparedStatement {
            if(cleanup)return statement
            statements.add(statement)
            try { checkRunning() } catch(error: Throwable) { statement.close(); statements.remove(statement); throw error }
            return object : PreparedStatement by statement {
                override fun close() { try { statement.close() } finally { statements.remove(statement) } }
            }
        }
        private fun tracked(statement: Statement): Statement {
            if(cleanup)return statement
            statements.add(statement)
            try { checkRunning() } catch(error: Throwable) { statement.close(); statements.remove(statement); throw error }
            return object : Statement by statement {
                override fun close() { try { statement.close() } finally { statements.remove(statement) } }
            }
        }

        private fun beforeStatement() {
            if(!cleanup)checkRunning()
            if(claim!=null) {
                if(raw.autoCommit) MaintenanceClaims.validate(coordination,claim)
                else if(!fenced) { MaintenanceClaims.fence(coordination,claim); fenced=true }
            }
        }
        override fun prepareStatement(sql: String): PreparedStatement { beforeStatement(); return tracked(raw.prepareStatement(sql)) }
        override fun createStatement(): Statement { beforeStatement(); return tracked(raw.createStatement()) }
        override fun commit() { try { raw.commit() } finally { fenced=false } }
        override fun rollback() { try { raw.rollback() } finally { fenced=false } }
        override fun close() {
            if(closed)return
            closed=true
            var failure: Throwable?=null
            try {
                if(!raw.isClosed) {
                    if(!raw.autoCommit) { raw.rollback(); raw.autoCommit=true }
                    raw.prepareStatement("SELECT set_config('statement_timeout',?,false)").use { statement ->
                        statement.setString(1,timeout); statement.execute()
                    }
                    if(raw.transactionIsolation!=isolation)raw.transactionIsolation=isolation
                    raw.setNetworkTimeout(direct,network)
                }
            } catch(error: Throwable) {
                failure=error
                try { raw.abort(direct) } catch(abort: Throwable) { error.addSuppressed(abort) }
            }
            try { raw.closeBorrowed() } catch(error: Throwable) { if(failure==null)failure=error else failure.addSuppressed(error) }
            finally { active.remove(raw) }
            failure?.let { throw it }
        }
    }
}
