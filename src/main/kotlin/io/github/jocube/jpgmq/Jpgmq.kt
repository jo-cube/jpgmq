package io.github.jocube.jpgmq

import org.flywaydb.core.Flyway
import java.sql.Connection
import java.sql.Types
import java.time.Duration
import javax.sql.DataSource

public object Jpgmq {
    /** Initializes storage and starts embedded maintenance. Close the handle before the caller's DataSource. */
    public fun start(dataSource: DataSource, scope: kotlinx.coroutines.CoroutineScope? = null): Maintenance {
        initialize(dataSource)
        return Maintenance(dataSource,scope)
    }

    /** Resets selected inactive group partitions; results become durable when the caller commits. */
    public fun resetOffsets(connection: Connection, group: String, partitions: Set<Int>, target: InitialOffset): Map<Int, Long> =
        GroupProgress.reset(connection, group, partitions, target)

    /** Initializes jpgmq using borrowed connections; the caller retains ownership of [dataSource]. */
    public fun initialize(dataSource: DataSource) {
        dataSource.connection.useBorrowed { connection ->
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

        Flyway.configure(Jpgmq::class.java.classLoader)
            .dataSource(dataSource)
            .defaultSchema("jpgmq")
            .schemas("jpgmq")
            .locations("classpath:jpgmq/db/migration")
            .validateMigrationNaming(true)
            .failOnMissingLocations(true)
            .load()
            .migrate()
    }

    /** Creates a topic or returns the identical existing definition, within the caller's transaction. */
    public fun createTopic(connection: Connection, config: TopicConfig): Topic {
        require(!connection.autoCommit) { "Topic creation requires a caller-managed transaction (autoCommit=false)." }
        val id = connection.prepareStatement(
            """
            INSERT INTO jpgmq.topics (name, partition_count, compacted, retention_millis, compaction_lag_millis, tombstone_retention_millis)
            VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (name) DO NOTHING RETURNING id
            """.trimIndent(),
        ).use { statement ->
            statement.setString(1, config.name)
            statement.setInt(2, config.partitionCount)
            statement.setBoolean(3, config.compacted)
            val retention = config.retention?.toMillis()
            if (retention == null) statement.setNull(4, Types.BIGINT) else statement.setLong(4, retention)
            statement.setLong(5, config.compactionLag.toMillis())
            statement.setObject(6, config.tombstoneRetention?.toMillis(), Types.BIGINT)
            statement.executeQuery().use { result -> if (result.next()) result.getLong(1) else null }
        }
        if (id != null) {
            connection.prepareStatement(
                """
                INSERT INTO jpgmq.partition_offsets (topic_id, partition_id, partition_count)
                SELECT ?, partition_id, ? FROM generate_series(0, ?) AS partition_id
                """.trimIndent(),
            ).use { statement ->
                statement.setLong(1, id)
                statement.setInt(2, config.partitionCount)
                statement.setInt(3, config.partitionCount - 1)
                statement.executeUpdate()
            }
            return Topic(id, config)
        }

        // A separate statement sees the winning insertion after ON CONFLICT waits at READ COMMITTED.
        val existing = connection.prepareStatement(
            "SELECT id, partition_count, compacted, retention_millis, compaction_lag_millis, tombstone_retention_millis FROM jpgmq.topics WHERE name = ?",
        ).use { statement ->
            statement.setString(1, config.name)
            statement.executeQuery().use { result ->
                check(result.next()) { "Topic '${config.name}' is not visible; retry the transaction." }
                val millis = result.getLong("retention_millis")
                val retention = if (result.wasNull()) null else Duration.ofMillis(millis)
                Topic(
                    result.getLong("id"),
                    TopicConfig(
                        config.name, result.getInt("partition_count"), result.getBoolean("compacted"), retention,
                        Duration.ofMillis(result.getLong("compaction_lag_millis")),
                        (result.getObject("tombstone_retention_millis") as Long?)?.let(Duration::ofMillis),
                    ),
                )
            }
        }
        require(existing.config == config) {
            "Topic '${config.name}' already exists with ${existing.config}; requested $config."
        }
        return existing
    }

    // Reserved ranges must be inserted as records in this same transaction before commit.
    @JvmSynthetic
    internal fun reserveOffsets(
        connection: Connection,
        counts: Map<TopicPartition, Int>,
    ): Map<TopicPartition, LongRange> {
        require(!connection.autoCommit) { "Offset reservation requires a caller-managed transaction (autoCommit=false)." }
        val ordered = counts.toSortedMap(compareBy<TopicPartition> { it.topicId }.thenBy { it.partition })
        require(ordered.values.all { it > 0 }) { "Reservation counts must be positive." }
        if (ordered.isEmpty()) return emptyMap()

        val keys = ordered.keys.joinToString(", ") { "(?, ?)" }
        val ranges = connection.prepareStatement(
            """
            SELECT topic_id, partition_id, next_offset FROM jpgmq.partition_offsets
            WHERE (topic_id, partition_id) IN ($keys)
            ORDER BY topic_id, partition_id FOR NO KEY UPDATE
            """.trimIndent(),
        ).use { statement ->
            ordered.keys.forEachIndexed { index, key ->
                statement.setLong(index * 2 + 1, key.topicId)
                statement.setInt(index * 2 + 2, key.partition)
            }
            statement.executeQuery().use { result ->
                buildMap {
                    while (result.next()) {
                        val key = TopicPartition(result.getLong("topic_id"), result.getInt("partition_id"))
                        val first = result.getLong("next_offset")
                        val end = Math.addExact(first, ordered.getValue(key).toLong())
                        put(key, first until end)
                    }
                }
            }
        }
        require(ranges.size == ordered.size) { "Unknown topic partitions: ${ordered.keys - ranges.keys}." }

        // Lock and validate the entire batch before changing any counters. Counter columns are not indexed.
        // JDBC batching still executes one UPDATE per partition. Update bounded groups together;
        // all row locks are already held, so the UPDATE plan cannot change lock acquisition order.
        for (chunk in ordered.entries.chunked(1024)) {
            val values = chunk.joinToString(", ") { "(?::bigint, ?::integer, ?::integer)" }
            connection.prepareStatement(
                """
                UPDATE jpgmq.partition_offsets p SET next_offset = p.next_offset + r.count
                FROM (VALUES $values) AS r(topic_id, partition_id, count)
                WHERE p.topic_id = r.topic_id AND p.partition_id = r.partition_id
                """.trimIndent(),
            ).use { statement ->
                chunk.forEachIndexed { index, (key, count) ->
                    statement.setLong(index * 3 + 1, key.topicId)
                    statement.setInt(index * 3 + 2, key.partition)
                    statement.setInt(index * 3 + 3, count)
                }
                check(statement.executeUpdate() == chunk.size) { "Incomplete offset reservation; roll back the transaction." }
            }
        }
        return ranges
    }
}
