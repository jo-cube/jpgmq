package io.jpgmq

import com.zaxxer.hikari.HikariDataSource
import io.jpgmq.admin.TopicAdmin
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.consumer.Consumer
import io.jpgmq.consumer.ConsumerConfig
import io.jpgmq.consumer.ConsumerImpl
import io.jpgmq.otel.Instrumentation
import io.jpgmq.producer.Producer
import io.jpgmq.producer.ProducerImpl
import io.jpgmq.watermark.WatermarkTracker
import io.opentelemetry.api.OpenTelemetry
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import javax.sql.DataSource

/**
 * Entry point for the jpgmq library. Constructed via the Builder pattern.
 *
 * Lifecycle:
 *   1. User creates Builder, configures DataSource
 *   2. build() validates inputs, applies Flyway migrations, returns client
 *   3. Client exposes admin operations (Phase 1) and producer/consumer factories
 *   4. close() releases all resources (connections, pool, coroutines)
 *
 * Thread safety: JpgmqClient instances are safe to share across threads.
 */
class JpgmqClient private constructor(
    /** Exposed for components that need direct connection access (e.g., WatermarkTracker). */
    val connectionManager: ConnectionManager,
    internal val instrumentation: Instrumentation,
    /** Access to topic and consumer group administration. */
    val admin: TopicAdmin,
    internal val watermarkTracker: WatermarkTracker,
    internal val scope: CoroutineScope,
    /** Retention job loop interval in milliseconds. Passed to RetentionJob on partition assignment. */
    internal val retentionIntervalMs: Long
) : AutoCloseable {

    /**
     * Create a new Producer instance.
     *
     * Lightweight — caches topic config internally. Thread-safe.
     * close() on the returned Producer releases only its internal state.
     */
    fun producer(): Producer = ProducerImpl(connectionManager, instrumentation)

    /**
     * Create a consumer for the specified group and topic.
     *
     * On creation:
     *   1. Validates group exists in pgmq_consumer_groups
     *   2. Validates config.topicName matches the group's registered topic
     *   3. Joins the group (INSERT membership, wait delay, rebalance)
     *   4. Acquires partition advisory locks on pinned connections
     *   5. Starts heartbeat background coroutine
     *
     * The consumer is ready to poll() immediately after this returns.
     *
     * @param config Consumer configuration (group, topic, timeouts).
     * @return A Consumer instance that is joined and has partition assignments.
     *
     * @throws IllegalStateException if group does not exist or topic mismatches.
     * @throws java.sql.SQLException on database errors during join.
     */
    suspend fun consumer(config: ConsumerConfig): Consumer {
        return ConsumerImpl.create(config, this)
    }

    /** Shut down all connections, cancel coroutines, and release resources. */
    override fun close() {
        scope.cancel("JpgmqClient closed")
        try {
            connectionManager.close()
        } catch (_: Exception) {
            // Pool may already be closed
        }
    }

    class Builder {
        private var dataSource: DataSource? = null
        private var maxPoolSize: Int = 10
        private var minIdle: Int = 2
        private var connectionTimeoutMs: Long = 30_000
        private var openTelemetry: OpenTelemetry = OpenTelemetry.noop()
        private var coroutineScope: CoroutineScope? = null
        private var retentionIntervalMs: Long = 60_000L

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
            require(size > 0) { "maxPoolSize must be > 0" }
            this.maxPoolSize = size
            return this
        }

        /** Optional. Minimum idle connections for HikariCP (default: 2). */
        fun minIdle(idle: Int): Builder {
            require(idle >= 0) { "minIdle must be >= 0" }
            this.minIdle = idle
            return this
        }

        /** Optional. Connection timeout in milliseconds (default: 30000). */
        fun connectionTimeoutMs(ms: Long): Builder {
            require(ms > 0) { "connectionTimeoutMs must be > 0" }
            this.connectionTimeoutMs = ms
            return this
        }

        /** Optional. OpenTelemetry instance for metrics and tracing (default: noop). */
        fun openTelemetry(otel: OpenTelemetry): Builder {
            this.openTelemetry = otel
            return this
        }

        /** Optional. Provide a custom CoroutineScope. Default: SupervisorJob() + Dispatchers.IO. */
        fun coroutineScope(scope: CoroutineScope): Builder {
            this.coroutineScope = scope
            return this
        }

        /** Optional. Retention job loop interval in milliseconds (default: 60000). */
        fun retentionIntervalMs(ms: Long): Builder {
            require(ms > 0) { "retentionIntervalMs must be > 0" }
            this.retentionIntervalMs = ms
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
            require(minIdle <= maxPoolSize) { "minIdle must be <= maxPoolSize" }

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
            val watermarkTracker = WatermarkTracker(connectionManager)
            val scope = coroutineScope?.let { parent ->
                CoroutineScope(parent.coroutineContext + SupervisorJob(parent.coroutineContext[Job]))
            } ?: CoroutineScope(SupervisorJob() + Dispatchers.IO)

            return JpgmqClient(connectionManager, instrumentation, topicAdmin, watermarkTracker, scope, retentionIntervalMs)
        }
    }
}
