package io.jpgmq

import com.zaxxer.hikari.HikariDataSource
import io.jpgmq.admin.TopicAdmin
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.otel.Instrumentation
import io.jpgmq.producer.Producer
import io.jpgmq.producer.ProducerImpl
import io.opentelemetry.api.OpenTelemetry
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
class JpgmqClient private constructor(
    /** Exposed for components that need direct connection access (e.g., WatermarkTracker). */
    val connectionManager: ConnectionManager,
    private val instrumentation: Instrumentation,
    /** Access to topic and consumer group administration. */
    val admin: TopicAdmin
) : AutoCloseable {

    /**
     * Create a new Producer instance.
     *
     * Lightweight — caches topic config internally. Thread-safe.
     * close() on the returned Producer releases only its internal state.
     */
    fun producer(): Producer = ProducerImpl(connectionManager, instrumentation)

    /** Shut down all connections and release resources. */
    override fun close() {
        connectionManager.close()
    }

    class Builder {
        private var dataSource: DataSource? = null
        private var maxPoolSize: Int = 10
        private var minIdle: Int = 2
        private var connectionTimeoutMs: Long = 30_000
        private var openTelemetry: OpenTelemetry = OpenTelemetry.noop()

        /**
         * REQUIRED. The raw (unpooled) DataSource for PostgreSQL connections.
         * Must NOT be a HikariDataSource — the library creates its own pool.
         */
        fun dataSource(dataSource: DataSource): Builder {
            this.dataSource = dataSource
            return this
        }

        /** Optional. Maximum pool size for HikariCP (default: 10). */
        fun maxPoolSize(size: Int): Builder {
            this.maxPoolSize = size
            return this
        }

        /** Optional. Minimum idle connections for HikariCP (default: 2). */
        fun minIdle(idle: Int): Builder {
            this.minIdle = idle
            return this
        }

        /** Optional. Connection timeout in milliseconds (default: 30000). */
        fun connectionTimeoutMs(ms: Long): Builder {
            this.connectionTimeoutMs = ms
            return this
        }

        /** Optional. OpenTelemetry instance for metrics and tracing (default: noop). */
        fun openTelemetry(otel: OpenTelemetry): Builder {
            this.openTelemetry = otel
            return this
        }

        /**
         * Build the client. Applies Flyway migrations (idempotent).
         *
         * @throws IllegalStateException if DataSource not configured
         * @throws IllegalArgumentException if DataSource is pre-pooled (HikariDataSource)
         */
        fun build(): JpgmqClient {
            val ds = dataSource
                ?: throw IllegalStateException("DataSource must be configured via dataSource()")

            require(ds !is HikariDataSource) {
                "JpgmqClient requires a raw (unpooled) DataSource. " +
                    "Do not pass HikariDataSource — the library manages its own pool internally."
            }

            val connectionManager = ConnectionManager(
                rawDataSource = ds,
                maxPoolSize = maxPoolSize,
                minIdle = minIdle,
                connectionTimeoutMs = connectionTimeoutMs
            )

            try {
                connectionManager.applyMigrations()
            } catch (e: Exception) {
                connectionManager.close()
                throw e
            }

            val instrumentation = Instrumentation(openTelemetry)
            val topicAdmin = TopicAdmin(connectionManager)
            return JpgmqClient(connectionManager, instrumentation, topicAdmin)
        }
    }
}
