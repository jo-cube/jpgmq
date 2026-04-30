# Internal Contract: ConnectionManager

**Package**: `io.jpgmq.connection`  
**Type**: Internal infrastructure (not directly exposed to library consumers)  
**Phase**: 1

---

## Contract

```kotlin
package io.jpgmq.connection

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
    dataSource: DataSource,
    maxPoolSize: Int = 10,
    minIdle: Int = 2,
    connectionTimeoutMs: Long = 30_000
) : AutoCloseable {

    /**
     * Execute a block with a pooled connection from HikariCP.
     * Connection is returned to pool on block completion (normal or exceptional).
     *
     * @throws IllegalStateException if ConnectionManager is closed
     * @throws java.sql.SQLException on connection acquisition failure
     */
    fun <T> withPooledConnection(block: (java.sql.Connection) -> T): T

    /**
     * Acquire a pinned connection directly from the underlying DataSource.
     * NOT from the HikariCP pool. autoCommit = true.
     *
     * Caller is responsible for closing the connection when advisory lock
     * is no longer needed. ConnectionManager tracks all pinned connections
     * for force-close on shutdown.
     *
     * @throws IllegalStateException if ConnectionManager is closed
     * @throws java.sql.SQLException on connection acquisition failure
     */
    fun acquirePinnedConnection(): java.sql.Connection

    /**
     * Run Flyway migrations using a pooled connection.
     * Idempotent — Flyway's schema lock prevents concurrent races.
     *
     * @throws IllegalStateException if ConnectionManager is closed
     * @throws org.flywaydb.core.api.FlywayException on migration failure
     */
    fun applyMigrations()

    /**
     * Shut down HikariCP pool and force-close all tracked pinned connections.
     * After close(), all methods throw IllegalStateException.
     *
     * Order:
     *   1. Force-close all tracked pinned connections (releases advisory locks)
     *   2. Shut down HikariCP pool (no grace period)
     *   3. Set closed flag
     */
    override fun close()
}
```

---

## Lifecycle States

```
ACTIVE ──close()──> CLOSED
  │                    │
  ├── withPooledConnection: OK     ├── withPooledConnection: IllegalStateException
  ├── acquirePinnedConnection: OK  ├── acquirePinnedConnection: IllegalStateException
  └── applyMigrations: OK          └── applyMigrations: IllegalStateException
```

## Configuration

| Parameter | Default | Description |
|-----------|---------|-------------|
| maxPoolSize | 10 | HikariCP maximum pool size |
| minIdle | 2 | HikariCP minimum idle connections |
| connectionTimeoutMs | 30000 | HikariCP connection acquisition timeout |

## Pinned Connection Tracking

- All pinned connections are tracked in a thread-safe collection
- On `close()`, each tracked pinned connection is force-closed
- Closing a pinned connection releases all session-scoped advisory locks held on it
- Pinned connections do NOT count against HikariCP pool maximum
