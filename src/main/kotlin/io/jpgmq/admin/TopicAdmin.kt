package io.jpgmq.admin

import io.jpgmq.connection.ConnectionManager
import io.jpgmq.internal.AdvisoryLockClass
import io.jpgmq.internal.AdvisoryLocks
import io.jpgmq.internal.Naming
import io.jpgmq.internal.advisoryLock
import io.jpgmq.internal.releaseAdvisoryLock

/**
 * Administrative operations for topics and consumer groups.
 * Accessed via JpgmqClient.admin.
 *
 * Thread safety: All methods are thread-safe. Concurrent calls serialize
 * via database advisory locks (blocking).
 */
class TopicAdmin(private val connectionManager: ConnectionManager) {

    /**
     * Create a topic with the specified configuration. Idempotent.
     */
    fun createTopic(config: TopicConfig): TopicCreateResult {
        Naming.validateTopicName(config.topicName)
        require(config.partitionCount in 1..256) {
            "partitionCount must be in 1..256, was: ${config.partitionCount}"
        }

        return connectionManager.withPooledConnection { conn ->
            val lockKey = AdvisoryLocks.topicDdlKey(config.topicName)
            conn.advisoryLock(AdvisoryLockClass.TOPIC_DDL, lockKey)
            try {
                conn.autoCommit = true

                // Create parent partitioned table
                val parentTable = Naming.topicTable(config.topicName)
                conn.createStatement().use { stmt ->
                    stmt.execute(
                        """
                        CREATE TABLE IF NOT EXISTS $parentTable (
                            partition_num SMALLINT NOT NULL,
                            "offset" BIGINT NOT NULL,
                            key BYTEA,
                            value BYTEA,
                            headers JSONB,
                            produced_at TIMESTAMPTZ NOT NULL DEFAULT now()
                        ) PARTITION BY LIST (partition_num)
                        """.trimIndent()
                    )
                }

                // Create partition tables, sequences, and indexes
                for (n in 0 until config.partitionCount) {
                    val partTable = Naming.partitionTable(config.topicName, n)
                    val seq = Naming.offsetSequence(config.topicName, n)
                    val brin = Naming.brinIndex(config.topicName, n)

                    conn.createStatement().use { stmt ->
                        stmt.execute(
                            "CREATE TABLE IF NOT EXISTS $partTable PARTITION OF $parentTable FOR VALUES IN ($n)"
                        )
                    }
                    conn.createStatement().use { stmt ->
                        stmt.execute("CREATE SEQUENCE IF NOT EXISTS $seq")
                    }
                    conn.createStatement().use { stmt ->
                        stmt.execute(
                            "CREATE INDEX IF NOT EXISTS $brin ON $partTable USING BRIN (\"offset\")"
                        )
                    }

                    if (config.compacted) {
                        val keyIdx = Naming.keyIndex(config.topicName, n)
                        conn.createStatement().use { stmt ->
                            stmt.execute(
                                "CREATE INDEX IF NOT EXISTS $keyIdx ON $partTable (key)"
                            )
                        }
                    }
                }

                // Insert metadata row
                val inserted = conn.prepareStatement(
                    """
                    INSERT INTO pgmq_topics (topic_name, partition_count, compacted, retention_ms)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (topic_name) DO NOTHING
                    """.trimIndent()
                ).use { stmt ->
                    stmt.setString(1, config.topicName)
                    stmt.setInt(2, config.partitionCount)
                    stmt.setBoolean(3, config.compacted)
                    if (config.retentionMs != null) {
                        stmt.setLong(4, config.retentionMs)
                    } else {
                        stmt.setNull(4, java.sql.Types.BIGINT)
                    }
                    stmt.executeUpdate()
                }

                if (inserted > 0) {
                    TopicCreateResult.Created(config)
                } else {
                    // Topic already existed — read existing config
                    val existing = readTopicConfig(conn, config.topicName)
                    TopicCreateResult.AlreadyExists(existing)
                }
            } finally {
                conn.releaseAdvisoryLock(AdvisoryLockClass.TOPIC_DDL, lockKey)
            }
        }
    }

    /**
     * Create a consumer group for an existing topic. Idempotent.
     */
    fun createConsumerGroup(config: ConsumerGroupConfig): ConsumerGroupCreateResult {
        return connectionManager.withPooledConnection { conn ->
            conn.autoCommit = true

            // Verify topic exists
            val topicExists = conn.prepareStatement(
                "SELECT partition_count FROM pgmq_topics WHERE topic_name = ?"
            ).use { stmt ->
                stmt.setString(1, config.topicName)
                stmt.executeQuery().use { rs -> rs.next() }
            }
            check(topicExists) {
                "Topic '${config.topicName}' does not exist. Create it first with createTopic()."
            }

            // Read partition count for offset initialization
            val partitionCount = conn.prepareStatement(
                "SELECT partition_count FROM pgmq_topics WHERE topic_name = ?"
            ).use { stmt ->
                stmt.setString(1, config.topicName)
                stmt.executeQuery().use { rs ->
                    rs.next()
                    rs.getInt("partition_count")
                }
            }

            // Insert group row
            val inserted = conn.prepareStatement(
                """
                INSERT INTO pgmq_consumer_groups (group_id, topic_name, initial_offset, rebalance_delay_ms)
                VALUES (?, ?, ?, ?)
                ON CONFLICT (group_id) DO NOTHING
                """.trimIndent()
            ).use { stmt ->
                stmt.setString(1, config.groupId)
                stmt.setString(2, config.topicName)
                stmt.setString(3, config.initialOffset.name.lowercase())
                stmt.setInt(4, config.rebalanceDelayMs)
                stmt.executeUpdate()
            }

            if (inserted > 0) {
                // Initialize offset rows
                for (n in 0 until partitionCount) {
                    val committedOffset = when (config.initialOffset) {
                        InitialOffset.EARLIEST -> -1L
                        InitialOffset.LATEST -> readLatestOffset(conn, config.topicName, n)
                    }

                    conn.prepareStatement(
                        """
                        INSERT INTO pgmq_offsets (group_id, topic_name, partition_num, committed_offset)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT (group_id, topic_name, partition_num) DO NOTHING
                        """.trimIndent()
                    ).use { stmt ->
                        stmt.setString(1, config.groupId)
                        stmt.setString(2, config.topicName)
                        stmt.setInt(3, n)
                        stmt.setLong(4, committedOffset)
                        stmt.executeUpdate()
                    }
                }
                ConsumerGroupCreateResult.Created(config)
            } else {
                // Group already existed — read existing config
                val existing = readConsumerGroupConfig(conn, config.groupId)
                ConsumerGroupCreateResult.AlreadyExists(existing)
            }
        }
    }

    /**
     * Read sequence state to determine latest offset for LATEST initialization.
     * For unused sequences (is_called=false): last_value - 1
     * For used sequences (is_called=true): last_value
     */
    private fun readLatestOffset(conn: java.sql.Connection, topicName: String, partitionNum: Int): Long {
        val seqName = Naming.offsetSequence(topicName, partitionNum)
        return conn.createStatement().use { stmt ->
            stmt.executeQuery("SELECT last_value, is_called FROM $seqName").use { rs ->
                rs.next()
                val lastValue = rs.getLong("last_value")
                val isCalled = rs.getBoolean("is_called")
                if (isCalled) lastValue else lastValue - 1
            }
        }
    }

    private fun readTopicConfig(conn: java.sql.Connection, topicName: String): TopicConfig {
        return conn.prepareStatement(
            "SELECT topic_name, partition_count, compacted, retention_ms FROM pgmq_topics WHERE topic_name = ?"
        ).use { stmt ->
            stmt.setString(1, topicName)
            stmt.executeQuery().use { rs ->
                rs.next()
                TopicConfig(
                    topicName = rs.getString("topic_name"),
                    partitionCount = rs.getInt("partition_count"),
                    compacted = rs.getBoolean("compacted"),
                    retentionMs = rs.getLong("retention_ms").let { if (rs.wasNull()) null else it }
                )
            }
        }
    }

    private fun readConsumerGroupConfig(conn: java.sql.Connection, groupId: String): ConsumerGroupConfig {
        return conn.prepareStatement(
            "SELECT group_id, topic_name, initial_offset, rebalance_delay_ms FROM pgmq_consumer_groups WHERE group_id = ?"
        ).use { stmt ->
            stmt.setString(1, groupId)
            stmt.executeQuery().use { rs ->
                rs.next()
                ConsumerGroupConfig(
                    groupId = rs.getString("group_id"),
                    topicName = rs.getString("topic_name"),
                    initialOffset = InitialOffset.valueOf(rs.getString("initial_offset").uppercase()),
                    rebalanceDelayMs = rs.getInt("rebalance_delay_ms")
                )
            }
        }
    }
}
