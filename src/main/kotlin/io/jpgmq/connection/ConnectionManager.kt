package io.jpgmq.connection

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.flywaydb.core.Flyway
import java.sql.Connection
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

/**
 * Manages database connections with two distinct categories:
 *
 * 1. POOLED (HikariCP): Short-lived, auto-returned after use block
 * 2. PINNED (direct DataSource): Long-lived, held until explicit close
 *
 * Invariant: Pinned connections are NEVER returned to the pool.
 * Invariant: After close(), all methods throw IllegalStateException.
 */
class ConnectionManager(
    private val rawDataSource: DataSource,
    maxPoolSize: Int = 10,
    minIdle: Int = 2,
    connectionTimeoutMs: Long = 30_000
) : AutoCloseable {

    private val closed = AtomicBoolean(false)
    private val pinnedConnections: MutableSet<Connection> =
        ConcurrentHashMap.newKeySet()

    private val pool: HikariDataSource

    init {
        val config = HikariConfig().apply {
            dataSource = rawDataSource
            maximumPoolSize = maxPoolSize
            minimumIdle = minIdle
            connectionTimeout = connectionTimeoutMs
            poolName = "jpgmq-pool"
        }
        pool = HikariDataSource(config)
    }

    /**
     * Execute a block with a pooled connection from HikariCP.
     * Connection is returned to pool on block completion (normal or exceptional).
     */
    fun <T> withPooledConnection(block: (Connection) -> T): T {
        checkNotClosed()
        val conn = pool.connection
        return try {
            block(conn)
        } finally {
            conn.close()
        }
    }

    /**
     * Acquire a pinned connection directly from the underlying DataSource.
     * NOT from the HikariCP pool. autoCommit = true.
     */
    fun acquirePinnedConnection(): Connection {
        checkNotClosed()
        val conn = rawDataSource.connection
        conn.autoCommit = true
        pinnedConnections.add(conn)
        return conn
    }

    fun releasePinnedConnection(conn: Connection) {
        pinnedConnections.remove(conn)
        try {
            if (!conn.isClosed) conn.close()
        } catch (_: Exception) {
            // Best effort
        }
    }

    /**
     * Run Flyway migrations using the raw DataSource.
     * Idempotent — Flyway's schema lock prevents concurrent races.
     */
    fun applyMigrations() {
        checkNotClosed()
        Flyway.configure()
            .dataSource(rawDataSource)
            .locations("classpath:db/migration")
            .load()
            .migrate()
    }

    /**
     * Shut down HikariCP pool and force-close all tracked pinned connections.
     */
    override fun close() {
        if (!closed.compareAndSet(false, true)) return

        // 1. Force-close all tracked pinned connections
        for (conn in pinnedConnections) {
            try {
                if (!conn.isClosed) conn.close()
            } catch (_: Exception) {
                // Best effort
            }
        }
        pinnedConnections.clear()

        // 2. Shut down HikariCP pool
        pool.close()
    }

    private fun checkNotClosed() {
        check(!closed.get()) { "ConnectionManager is closed" }
    }
}
