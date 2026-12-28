package io.github.jocube.jpgmq

import org.flywaydb.core.Flyway
import org.flywaydb.core.api.CoreErrorCode
import org.flywaydb.core.api.FlywayException
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.SQLTimeoutException
import java.time.Duration
import javax.sql.DataSource

/** Synchronous schema and topic operations on the calling thread. JDBC errors propagate as [SQLException]. */
public object Jpgmq {
    /**
     * Check PostgreSQL 18+ and migrate the jpgmq schema using borrowed connections. Allow Flyway several connections.
     * [requestTimeout] defaults to 30 seconds per timed statement. Bound checkout separately.
     * Throws [SQLException] for connection errors or [IllegalStateException] for unsupported servers and migration failures.
     */
    @JvmStatic
    @Throws(SQLException::class)
    @JvmOverloads
    public fun initialize(dataSource: DataSource, requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT): Unit = try {
        val pool = TimedSource(dataSource, requestTimeout)
        pool.borrow { connection ->
            val product = connection.metaData.databaseProductName
            check(product == "PostgreSQL") {
                "jpgmq requires PostgreSQL 18 or newer; connected to $product."
            }
            connection.createStatement().use { statement ->
                statement.executeQuery("SHOW server_version_num").use { result ->
                    check(result.next()) { "PostgreSQL did not return server_version_num." }
                    val version = result.getInt(1)
                    check(version >= 180000) {
                        "jpgmq requires PostgreSQL 18 or newer; connected to PostgreSQL " +
                            "${connection.metaData.databaseProductVersion} (server_version_num=$version)."
                    }
                }
            }
        }

        val migrations = object : DataSource by pool {
            override fun getConnection(): Connection = migrationConnection(pool.connection)
        }
        flyway().dataSource(migrations).load().migrate()
        Unit
    } catch (e: SQLException) {
        val hint = when (e.sqlState?.take(2)) {
            "08", "28" -> " Check the owner connection."
            else -> ""
        }
        throw SQLException("${e.initializationReason()} Nothing was changed.$hint", e.sqlState, e)
    } catch (e: Exception) {
        val sql = generateSequence<Throwable>(e) { it.cause }.filterIsInstance<SQLException>().firstOrNull()
        val reason = when ((e as? FlywayException)?.errorCode) {
            CoreErrorCode.VALIDATE_ERROR ->
                "Migration history differs. There is no upgrade from 0.1.0-alpha.1. " +
                    "For that version, preserve the old data and start with an empty jpgmq schema. " +
                    "Otherwise check that the jpgmq version matches the migration history."
            CoreErrorCode.NON_EMPTY_SCHEMA_WITHOUT_SCHEMA_HISTORY_TABLE ->
                "The jpgmq schema has no migration history. Use an empty schema for a new installation."
            null -> e.message
            else -> sql?.initializationReason() ?: e.message
        }
        throw IllegalStateException("Could not initialize jpgmq. Nothing was changed in existing topics. $reason", e)
    }

    private fun SQLException.initializationReason() = when {
        sqlState == "42501" -> "${diagnostic()} Run Jpgmq.initialize with the schema owner."
        this is SQLTimeoutException && sqlState == "57014" ->
            "${diagnostic()} For a longer statement, increase requestTimeout."
        else -> diagnostic()
    }

    // Flyway restores the path it first sees. Restore the pool's own path on return.
    private fun migrationConnection(c: Connection): Connection = try {
        val auto = c.autoCommit
        if (!auto) c.autoCommit = true
        val path = c.createStatement().use { s ->
            val original = s.executeQuery("SHOW search_path").use { it.next(); it.getString(1) }
            s.execute("SET search_path = pg_catalog, pg_temp")
            original
        }
        object : Connection by c {
            override fun close() = c.useBorrowed {
                c.prepareStatement("SELECT pg_catalog.set_config('search_path', ?, false)").use {
                    it.setString(1, path); it.execute()
                }
                if (!auto) c.autoCommit = false
            }
        }
    } catch (failure: Throwable) {
        c.useBorrowed { throw failure }
    }

    @JvmSynthetic
    internal fun flyway() = Flyway.configure(Jpgmq::class.java.classLoader)
        .defaultSchema("jpgmq")
        .schemas("jpgmq")
        .locations("classpath:jpgmq/db/migration")
        .validateMigrationNaming(true)
        .failOnMissingLocations(true)
        .lockRetryCount(-1)

    /** Create or reopen in a borrowed transaction. Commit before returning, even with auto-commit off. */
    @JvmStatic
    @JvmOverloads
    @Throws(SQLException::class)
    public fun createTopic(dataSource: DataSource, config: TopicConfig, requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT): Topic =
        TimedSource(dataSource, requestTimeout).transaction { create(it, config) }

    /**
     * Create or reopen an identical topic at READ COMMITTED. A conflicting definition throws [IllegalArgumentException].
     * With auto-commit, run one transaction and restore auto-commit. Otherwise the caller commits or rolls back.
     */
    @JvmStatic
    @Throws(SQLException::class)
    public fun createTopic(connection: Connection, config: TopicConfig): Topic =
        if (connection.autoCommit) inTransaction(connection, auto = true) { create(it, config) } else create(connection, config)

    private fun create(connection: Connection, config: TopicConfig): Topic {
        val message = "Run createTopic as the owner of schema jpgmq."
        val created = connection.prepareStatement("""
            WITH owner AS (
                SELECT pg_catalog.pg_get_userbyid(nspowner)=current_user AS allowed
                FROM pg_catalog.pg_namespace WHERE nspname='jpgmq'
            ), created AS (
                INSERT INTO jpgmq.topics ($columns)
                SELECT ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ? FROM owner WHERE allowed
                ON CONFLICT (name) DO NOTHING RETURNING id
            )
            SELECT $result, $utf8, allowed FROM owner LEFT JOIN created ON true
        """).use { statement ->
            statement.setString(1, config.name)
            statement.setInt(2, config.partitions)
            statement.setLong(3, config.retention.toMillis())
            statement.setString(4, config.partitioner.name)
            statement.setString(5, config.compression.name)
            statement.setBoolean(6, config.keyLookup)
            statement.setInt(7, config.segments)
            statement.setInt(8, config.maxMessageBytes)
            statement.setString(9, config.cleanupPolicy.name)
            statement.setLong(10, config.minCompactionLag.toMillis())
            statement.setLong(11, config.maxCompactionLag.toMillis())
            statement.setDouble(12, config.minCleanableDirtyRatio)
            statement.setLong(13, config.deleteRetention.toMillis())
            statement.queryTopic(message).use { rows ->
                if (!rows.next() || !rows.getBoolean(4)) throw SQLException(message, "42501")
                val id = rows.getLong(1)
                if (rows.wasNull()) null else Topic(id, config, rowLimit(rows.getInt(2)), rows.getBoolean(3))
            }
        }
        if (created != null) {
            try {
                createLog(connection, created)
            } catch (e: SQLException) {
                if (config.compression != Compression.LZ4 || e.message?.contains("lz4", ignoreCase = true) != true) throw e
                throw SQLException("${e.diagnostic()} Try Compression.OFF on servers without LZ4.", e.sqlState, e)
            }
            return created
        }

        // A fresh READ COMMITTED snapshot sees the winner after ON CONFLICT waits.
        return openTopic(connection, config.name).also {
            require(it.config == config) { "Topic ${config.name} already exists with ${it.config.differences(config)}." }
        }
    }

    private fun TopicConfig.differences(requested: TopicConfig) = listOf(
        TopicConfig::partitions, TopicConfig::retention, TopicConfig::partitioner, TopicConfig::compression,
        TopicConfig::keyLookup, TopicConfig::segments, TopicConfig::maxMessageBytes, TopicConfig::cleanupPolicy,
        TopicConfig::minCompactionLag, TopicConfig::maxCompactionLag, TopicConfig::minCleanableDirtyRatio, TopicConfig::deleteRetention,
    ).mapNotNull { setting ->
        val stored = setting(this)
        val wanted = setting(requested)
        if (stored == wanted) null else "${setting.name}=$stored (requested $wanted)"
    }.joinToString()

    private fun PreparedStatement.queryTopic(ownerHint: String? = null) = try { executeQuery() } catch (e: SQLException) {
        val hint = when (e.sqlState) {
            "42P01" -> "Missing jpgmq.topics. Run Jpgmq.initialize once as the schema owner."
            "42501" -> ownerHint ?: throw e
            else -> throw e
        }
        throw SQLException(hint, e.sqlState, e)
    }

    private const val columns = "name, partitions, retention_millis, partitioner, compression, key_lookup, slots, max_message_bytes, " +
        "cleanup_policy, min_compaction_lag_millis, max_compaction_lag_millis, min_cleanable_dirty_ratio, delete_retention_millis"
    private const val utf8 = "pg_catalog.current_setting('server_encoding') = 'UTF8'"
    private const val result = "id, pg_catalog.current_setting('block_size')::int"

    /** Read a topic on a borrowed connection. A missing topic throws [IllegalStateException]. */
    @JvmStatic
    @JvmOverloads
    @Throws(SQLException::class)
    public fun openTopic(dataSource: DataSource, name: String, requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT): Topic =
        TimedSource(dataSource, requestTimeout).borrow { openTopic(it, name) }

    /** Read a definition on the supplied connection. Throws [IllegalStateException] if no such topic is visible. */
    @JvmStatic
    @Throws(SQLException::class)
    public fun openTopic(connection: Connection, name: String): Topic =
        connection.prepareStatement("SELECT $result, $columns, $utf8 FROM jpgmq.topics WHERE name = ?::pg_catalog.text").use { statement ->
            statement.setString(1, name)
            statement.queryTopic().use { rows ->
                check(rows.next()) { "Topic $name not found. Check creation and transaction visibility." }
                val stored = TopicConfig(rows.getString(3), rows.getInt(4)) {
                    retention = Duration.ofMillis(rows.getLong(5))
                    partitioner = setting(name, "partitioner", rows.getString(6))
                    compression = setting(name, "compression", rows.getString(7))
                    keyLookup = rows.getBoolean(8)
                    segments = rows.getInt(9)
                    maxMessageBytes = rows.getInt(10)
                    cleanupPolicy = setting(name, "cleanup_policy", rows.getString(11))
                    minCompactionLag = Duration.ofMillis(rows.getLong(12))
                    maxCompactionLag = Duration.ofMillis(rows.getLong(13))
                    minCleanableDirtyRatio = rows.getDouble(14)
                    deleteRetention = Duration.ofMillis(rows.getLong(15))
                }
                Topic(rows.getLong(1), stored, rowLimit(rows.getInt(2)), rows.getBoolean(16))
            }
        }

    private inline fun <reified T : Enum<T>> setting(topic: String, column: String, value: String): T =
        kotlin.enums.enumEntries<T>().firstOrNull { it.name == value }
            ?: error("Topic $topic uses unknown $column '$value'. Upgrade jpgmq.")

    private fun createLog(connection: Connection, topic: Topic) {
        val id = topic.id
        val log = "jpgmq.log_$id"
        val storage = when (topic.config.compression) {
            Compression.LZ4 -> "COMPRESSION lz4"
            Compression.OFF -> "STORAGE EXTERNAL"
        }
        val keyCheck = if (topic.compacted) "CHECK (pg_catalog.array_position(keys, NULL) IS NULL)" else ""
        val prints = if (topic.config.keyLookup) {
            "key_prints IS NOT NULL AND pg_catalog.cardinality(key_prints) = pg_catalog.cardinality(keys)"
        } else "key_prints IS NULL"
        connection.createStatement().use { statement ->
            statement.execute(
                """
                CREATE TABLE $log (
                    base_offset bigint NOT NULL CHECK (base_offset >= 0),
                    last_offset bigint NOT NULL,
                    appended_at pg_catalog.timestamptz NOT NULL DEFAULT pg_catalog.clock_timestamp(),
                    partition_id integer NOT NULL CHECK (partition_id BETWEEN 0 AND ${topic.config.partitions - 1}),
                    bytes integer NOT NULL CHECK (bytes BETWEEN 0 AND 4194304),
                    slot smallint NOT NULL,
                    keys pg_catalog.bytea[] $storage NOT NULL $keyCheck,
                    vals pg_catalog.bytea[] $storage NOT NULL,
                    headers pg_catalog.text[] $storage,
                    key_prints integer[],
                    CHECK (pg_catalog.cardinality(keys) BETWEEN 1 AND ${topic.rowLimit}),
                    CHECK (last_offset - base_offset + 1 = pg_catalog.cardinality(keys)),
                    CHECK (pg_catalog.cardinality(vals) = pg_catalog.cardinality(keys)),
                    CHECK (headers IS NULL OR pg_catalog.cardinality(headers) = pg_catalog.cardinality(keys)),
                    CHECK ($prints),
                    PRIMARY KEY (partition_id, last_offset, slot) INCLUDE (key_prints)
                ) PARTITION BY LIST (slot)
                """.trimIndent(),
            )
            repeat(topic.slots) { slot ->
                statement.execute("CREATE TABLE ${log}_$slot PARTITION OF $log FOR VALUES IN ($slot)")
            }
            if (topic.compacted) {
                statement.execute(
                    """
                    CREATE TABLE jpgmq.latest_$id (
                        record_offset bigint NOT NULL CHECK (record_offset >= 0),
                        appended_at pg_catalog.timestamptz NOT NULL,
                        compacted_at pg_catalog.timestamptz NOT NULL,
                        partition_id integer NOT NULL CHECK (partition_id BETWEEN 0 AND ${topic.config.partitions - 1}),
                        key_hash pg_catalog.bytea NOT NULL,
                        key pg_catalog.bytea $storage NOT NULL,
                        value pg_catalog.bytea $storage,
                        headers pg_catalog.text $storage,
                        PRIMARY KEY (partition_id, key_hash),
                        UNIQUE (partition_id, record_offset)
                    )
                    """.trimIndent(),
                )
                statement.execute("CREATE INDEX ON jpgmq.latest_$id (partition_id, record_offset) WHERE value IS NULL")
                statement.executeUpdate(
                    "UPDATE jpgmq.topics SET idle_leaf='${log}_0'::pg_catalog.regclass, idle_inserts=0, " +
                        "next_run=pg_catalog.clock_timestamp()+interval '1 minute' WHERE id=$id",
                )
                statement.executeUpdate(
                    "INSERT INTO jpgmq.floors (topic_id, partition_id) SELECT $id, pg_catalog.generate_series(0, ${topic.config.partitions - 1})",
                )
            }
            // Topic names are restricted to ASCII. '$' cannot occur in a short name.
            val name = "messages_${topic.config.name}"
            val suffix = "$" + id
            val view = if (name.length <= 63) name else name.take(63 - suffix.length) + suffix
            val history = if (topic.compacted) """
                JOIN jpgmq.floors f ON f.topic_id=$id AND f.partition_id=l.partition_id
                    AND l.base_offset>=f.compacted_to
                UNION ALL
                SELECT v.partition_id, v.record_offset, v.appended_at, jpgmq.utf8(v.key),
                       jpgmq.utf8(v.value), v.key, v.value, v.headers::pg_catalog.json
                FROM jpgmq.latest_$id v JOIN jpgmq.floors f ON f.topic_id=$id AND f.partition_id=v.partition_id
                    AND v.record_offset<f.compacted_to
            """ else ""
            statement.execute(
                """
                CREATE VIEW jpgmq."$view" AS
                SELECT m.* FROM $log l
                CROSS JOIN LATERAL jpgmq.expand_messages(
                    l.partition_id, l.base_offset, l.appended_at, l.keys, l.vals, l.headers
                ) m
                $history
                """.trimIndent(),
            )
            statement.executeUpdate(
                "INSERT INTO jpgmq.heads (topic_id, partition_id) SELECT $id, pg_catalog.generate_series(0, ${topic.config.partitions - 1})",
            )
        }
    }
}
