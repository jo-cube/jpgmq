# Public API Contract: JpgmqClient (Builder)

**Package**: `io.jpgmq`  
**Type**: Library entry point  
**Phase**: 1

---

## Contract

```kotlin
package io.jpgmq

import javax.sql.DataSource

/**
 * Entry point for the jpgmq library. Constructed via the Builder pattern.
 *
 * Lifecycle:
 *   1. User creates Builder, configures DataSource
 *   2. build() validates inputs, applies Flyway migrations, returns client
 *   3. Client exposes admin operations (Phase 1) and future producer/consumer factories
 *   4. close() releases all resources (connections, pool)
 *
 * Thread safety: JpgmqClient instances are safe to share across threads.
 */
class JpgmqClient private constructor(/* internal */) : AutoCloseable {

    /** Access to topic and consumer group administration. */
    val admin: TopicAdmin

    /** Shut down all connections and release resources. */
    override fun close()

    class Builder {
        /**
         * REQUIRED. The raw (unpooled) DataSource for PostgreSQL connections.
         * Must NOT be a HikariDataSource — the library creates its own pool.
         *
         * @throws IllegalArgumentException if dataSource is a HikariDataSource
         */
        fun dataSource(dataSource: DataSource): Builder

        /**
         * Optional. Maximum pool size for HikariCP (default: 10).
         */
        fun maxPoolSize(size: Int): Builder

        /**
         * Optional. Minimum idle connections for HikariCP (default: 2).
         */
        fun minIdle(idle: Int): Builder

        /**
         * Optional. Connection timeout in milliseconds (default: 30000).
         */
        fun connectionTimeoutMs(ms: Long): Builder

        /**
         * Build the client. Applies Flyway migrations (idempotent).
         *
         * @throws IllegalStateException if DataSource not configured
         * @throws IllegalArgumentException if DataSource is pre-pooled (HikariDataSource)
         * @throws org.flywaydb.core.api.FlywayException on migration failure
         * @throws java.sql.SQLException on database connection failure
         */
        fun build(): JpgmqClient
    }
}
```

---

## Preconditions

- Caller provides a raw `javax.sql.DataSource` (e.g., `org.postgresql.ds.PGSimpleDataSource`)
- PostgreSQL 17 database is reachable
- Caller has DDL privileges on the target schema (for Flyway migrations)

## Postconditions

- All `pgmq_*` metadata tables exist in the database
- Internal HikariCP pool is active and sized per configuration
- Client is ready for admin operations

## Error Cases

| Condition | Exception | Message |
|-----------|-----------|---------|
| No DataSource configured | `IllegalStateException` | "DataSource must be configured via dataSource()" |
| HikariDataSource passed | `IllegalArgumentException` | "JpgmqClient requires a raw (unpooled) DataSource..." |
| Database unreachable | `SQLException` | Propagated from HikariCP/Flyway |
| Migration failure | `FlywayException` | Propagated from Flyway |

## Concurrency Guarantees

- Multiple `JpgmqClient` instances can be built concurrently against the same database
- Flyway's schema lock serializes migration application
- Both instances will return usable clients
