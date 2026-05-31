# jpgmq — Low Level Design

**Version:** 1.1  
**Status:** Draft  
**Last Updated:** 2026-05-01

---

## 1. Project Structure

```
jpgmq/
├── build.gradle.kts
├── settings.gradle.kts
├── docker/
│   ├── docker-compose.yml          # integration test environment
│   └── docker-compose.yml          # CI/local integration test environment
├── scripts/
│   ├── test-up.sh                  # start compose, wait for health
│   └── test-down.sh
└── src/
    ├── main/
    │   ├── kotlin/
    │   │   └── io/jpgmq/
    │   │       ├── JpgmqClient.kt          # entry point / builder
    │   │       ├── admin/
    │   │       │   └── TopicAdmin.kt
    │   │       ├── producer/
    │   │       │   ├── Producer.kt
    │   │       │   ├── ProducerRecord.kt
    │   │       │   └── BatchAccumulator.kt
    │   │       ├── consumer/
    │   │       │   ├── Consumer.kt
    │   │       │   ├── ConsumerRecord.kt
    │   │       │   ├── PartitionFetcher.kt
    │   │       │   └── OffsetStore.kt
    │   │       ├── rebalance/
    │   │       │   ├── RebalanceCoordinator.kt
    │   │       │   └── MembershipHeartbeat.kt
    │   │       ├── watermark/
    │   │       │   └── WatermarkTracker.kt
    │   │       ├── retention/
    │   │       │   └── RetentionJob.kt
    │   │       ├── connection/
    │   │       │   └── ConnectionManager.kt
    │   │       ├── otel/
    │   │       │   └── Instrumentation.kt
    │   │       └── internal/
    │   │           ├── AdvisoryLocks.kt
    │   │           ├── Naming.kt
    │   │           └── PartitionSelector.kt
    │   └── resources/
    │       └── db/migration/
    │           ├── V1__create_metadata_tables.sql
    │           └── V2__add_rebalance_epoch.sql
    └── test/
        ├── kotlin/
        │   └── io/jpgmq/
        │       ├── admin/
        │       │   └── TopicAdminIntegrationTest.kt
        │       ├── producer/
        │       │   ├── ProducerIntegrationTest.kt
        │       │   └── BatchAccumulatorTest.kt        # unit
        │       ├── consumer/
        │       │   ├── ConsumerIntegrationTest.kt
        │       │   └── OffsetStoreTest.kt             # unit
        │       ├── rebalance/
        │       │   └── RebalanceCoordinatorIntegrationTest.kt
        │       ├── watermark/
        │       │   └── WatermarkTrackerIntegrationTest.kt
        │       ├── retention/
        │       │   └── RetentionJobIntegrationTest.kt
        │       ├── internal/
        │       │   ├── PartitionSelectorTest.kt       # unit
        │       │   ├── NamingTest.kt                  # unit
        │       │   └── StickyRoundRobinTest.kt        # unit
        │       └── e2e/
        │           ├── ProducerConsumerE2ETest.kt
        │           ├── CompactionE2ETest.kt
        │           ├── RebalanceE2ETest.kt
        │           └── DistributedTracingE2ETest.kt
        └── resources/
            └── logback-test.xml
```

---

## 2. Flyway Migration

### V1__create_metadata_tables.sql

This creates the initial `pgmq_*` metadata tables. `V2__add_rebalance_epoch.sql` adds the consumer-group rebalance epoch used by heartbeat polling. Topic tables are NOT Flyway-managed.

```sql
CREATE TABLE pgmq_topics (
    topic_name        TEXT      PRIMARY KEY,
    partition_count   SMALLINT  NOT NULL DEFAULT 4,
    compacted         BOOL      NOT NULL DEFAULT false,
    retention_ms      BIGINT,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE pgmq_consumer_groups (
    group_id            TEXT    PRIMARY KEY,
    topic_name          TEXT    NOT NULL REFERENCES pgmq_topics(topic_name),
    initial_offset      TEXT    NOT NULL DEFAULT 'latest'
                                CHECK (initial_offset IN ('earliest', 'latest')),
    rebalance_delay_ms  INT     NOT NULL DEFAULT 500,
    rebalance_epoch     INT     NOT NULL DEFAULT 0,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE pgmq_group_members (
    group_id         TEXT        NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    member_id        TEXT        NOT NULL,
    status           TEXT        NOT NULL DEFAULT 'joining'
                                 CHECK (status IN ('joining', 'stable', 'leaving')),
    rebalance_epoch  INT         NOT NULL DEFAULT 0,
    heartbeat_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    joined_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, member_id)
);

CREATE INDEX ON pgmq_group_members (group_id, heartbeat_at);

CREATE TABLE pgmq_partition_assignments (
    group_id      TEXT     NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    topic_name    TEXT     NOT NULL,
    partition_num SMALLINT NOT NULL,
    member_id     TEXT     NOT NULL,
    epoch         INT      NOT NULL DEFAULT 0,
    PRIMARY KEY (group_id, topic_name, partition_num)
);

CREATE TABLE pgmq_offsets (
    group_id         TEXT     NOT NULL REFERENCES pgmq_consumer_groups(group_id),
    topic_name       TEXT     NOT NULL,
    partition_num    SMALLINT NOT NULL,
    committed_offset BIGINT   NOT NULL DEFAULT -1,
    updated_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (group_id, topic_name, partition_num)
);

CREATE TABLE pgmq_inflight_offsets (
    topic_name    TEXT        NOT NULL,
    partition_num SMALLINT    NOT NULL,
    offset        BIGINT      NOT NULL,
    producer_id   TEXT        NOT NULL,
    acquired_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic_name, partition_num, offset)
);

CREATE INDEX ON pgmq_inflight_offsets (topic_name, partition_num, acquired_at);
```

---

## 3. Internal Utilities

### AdvisoryLocks.kt

```kotlin
package io.jpgmq.internal

object AdvisoryLockClass {
    const val TOPIC_DDL        = 1
    const val PARTITION_CONSUMER = 2
    const val REBALANCE        = 3
    const val RETENTION        = 4
}

object AdvisoryLocks {
    fun topicDdlKey(topicName: String): Int =
        topicName.hashCode()

    fun partitionKey(groupId: String, topicName: String, partitionNum: Int): Int =
        "$groupId:$topicName:$partitionNum".hashCode()

    fun rebalanceKey(groupId: String, topicName: String): Int =
        (groupId + topicName).hashCode()

    fun retentionKey(topicName: String, partitionNum: Int): Int =
        "retention:$topicName:$partitionNum".hashCode()
}

// Extension on java.sql.Connection
fun java.sql.Connection.tryAdvisoryLock(cls: Int, key: Int): Boolean {
    prepareStatement("SELECT pg_try_advisory_lock(?, ?)").use { stmt ->
        stmt.setInt(1, cls)
        stmt.setInt(2, key)
        stmt.executeQuery().use { rs ->
            rs.next()
            return rs.getBoolean(1)
        }
    }
}

fun java.sql.Connection.advisoryLock(cls: Int, key: Int) {
    prepareStatement("SELECT pg_advisory_lock(?, ?)").use { stmt ->
        stmt.setInt(1, cls)
        stmt.setInt(2, key)
        stmt.executeQuery()  // blocks until lock acquired
    }
}

fun java.sql.Connection.releaseAdvisoryLock(cls: Int, key: Int) {
    prepareStatement("SELECT pg_advisory_unlock(?, ?)").use { stmt ->
        stmt.setInt(1, cls)
        stmt.setInt(2, key)
        stmt.executeQuery()
    }
}
```

### Naming.kt

```kotlin
package io.jpgmq.internal

object Naming {
    private val TOPIC_NAME_PATTERN = Regex("[a-z0-9_]+")

    fun topicTable(topicName: String) = "topic_$topicName"
    fun partitionTable(topicName: String, n: Int) = "topic_${topicName}_p$n"
    fun offsetSequence(topicName: String, n: Int) = "topic_${topicName}_p${n}_offset_seq"
    fun brinIndex(topicName: String, n: Int) = "topic_${topicName}_p${n}_offset_brin"
    fun keyIndex(topicName: String, n: Int) = "topic_${topicName}_p${n}_key_idx"

    fun validateTopicName(name: String) {
        require(name.matches(TOPIC_NAME_PATTERN)) {
            "Topic name must match [a-z0-9_]+, got: $name"
        }
    }
}
```

### PartitionSelector.kt

```kotlin
package io.jpgmq.internal

import com.google.common.hash.Hashing
import java.util.concurrent.ThreadLocalRandom

class PartitionSelector(private val partitionCount: Int) {

    init {
        require(partitionCount > 0) { "partitionCount must be > 0, got: $partitionCount" }
    }

    /**
     * Selects a partition for the given key.
     * - Non-null key: deterministic via Murmur3 hash mod partitionCount.
     * - Null key: random partition via ThreadLocalRandom (thread-safe).
     */
    fun select(key: ByteArray?): Int {
        if (key == null) return ThreadLocalRandom.current().nextInt(partitionCount)
        val hash = Hashing.murmur3_32_fixed().hashBytes(key).asInt()
        val mod = hash % partitionCount
        return if (mod < 0) mod + partitionCount else mod
    }
}
```

---

## 3.1 ConnectionManager

```kotlin
package io.jpgmq.connection

/**
 * Manages all database connections for the jpgmq library.
 * Two connection categories with distinct lifecycle semantics:
 *
 * 1. POOLED connections (via HikariCP):
 *    - Used for: producer writes, metadata reads/writes, admin operations,
 *      inflight watermark registration, heartbeat updates, offset commits.
 *    - Lifecycle: borrowed from pool for a single operation, returned immediately
 *      via try/finally or use{} blocks.
 *    - Thread safety: pool is thread-safe; connections are not shared across threads.
 *
 * 2. PINNED connections (bypassing HikariCP):
    *    - Used for: consumer partition advisory locks, partition fetch queries,
    *      and retention job advisory locks.
    *    - Lifecycle: acquired from the underlying DataSource directly and released
    *      through releasePinnedConnection(). NEVER returned to the pool.
 *    - The advisory lock is session-scoped; returning the connection would release it.
 *    - Released on: graceful leave, rebalance revocation, or connection failure.
 *
 * Invariants:
 *   - Pinned connections are never mixed with pooled connections.
 *   - A pinned connection failure (e.g., network drop) releases all advisory locks
 *     held on that connection (Postgres session-scope semantics).
 *   - The HikariCP pool is sized to accommodate pooled operations only; pinned
 *     connections do not count against the pool maximum.
 *   - close() shuts down the HikariCP pool and closes all pinned connections.
 *
 * Flyway integration:
 *   - applyMigrations() uses a pooled connection to run Flyway. The Flyway
 *     schema lock prevents concurrent migration races across instances.
 */
class ConnectionManager(private val dataSource: javax.sql.DataSource) : AutoCloseable {

    /**
     * Execute a block with a pooled connection. Connection is returned to the pool
     * on block completion (normal or exceptional).
     */
    fun <T> withPooledConnection(block: (java.sql.Connection) -> T): T { TODO() }

    /**
     * Acquire a pinned connection from the underlying DataSource (NOT the pool).
     * The caller is responsible for holding this connection and closing it when
     * the advisory lock is no longer needed.
     *
     * The returned connection has autoCommit=true by default.
     */
    fun acquirePinnedConnection(): java.sql.Connection { TODO() }

    /**
     * Release a pinned connection and remove it from lifecycle tracking.
     */
    fun releasePinnedConnection(conn: java.sql.Connection) { TODO() }

    /**
     * Run Flyway migrations. Idempotent — uses Flyway's built-in schema lock.
     * Called once during JpgmqClient.build().
     */
    fun applyMigrations() { TODO() }

    /**
     * Shut down the pool and close all pinned connections.
     * After close(), all connection methods throw IllegalStateException.
     */
    override fun close() { TODO() }
}
```

---

## 4. TopicAdmin

```kotlin
package io.jpgmq.admin

data class TopicConfig(
    val topicName: String,
    val partitionCount: Int = 4,
    val compacted: Boolean = false,
    val retentionMs: Long? = null
)

data class ConsumerGroupConfig(
    val groupId: String,
    val topicName: String,
    val initialOffset: InitialOffset = InitialOffset.LATEST,
    val rebalanceDelayMs: Int = 500
)

enum class InitialOffset { EARLIEST, LATEST }

class TopicAdmin(private val connectionManager: ConnectionManager) {

    /**
     * Creates a topic idempotently. Acquires a per-topic blocking advisory lock
     * so concurrent callers wait rather than fail.
     *
     * Preconditions: None (can be called before any records exist).
     * Postconditions: topic table, partition tables, sequences, indexes,
     *                 and pgmq_topics row all exist.
     * Idempotency: Safe to call multiple times. If the topic already exists,
     *              the existing configuration is preserved regardless of the
     *              parameters passed (first createTopic() wins).
     * Concurrency: Blocking advisory lock ensures concurrent callers serialize.
     *              After the lock holder creates the topic, subsequent callers'
     *              IF NOT EXISTS DDL and ON CONFLICT DO NOTHING are no-ops.
     */
    fun createTopic(config: TopicConfig) {
        Naming.validateTopicName(config.topicName)
        require(config.partitionCount in 1..256) {
            "partitionCount must be 1..256, got: ${config.partitionCount}"
        }

        connectionManager.withPooledConnection { conn ->
            // Blocking lock — waits if another instance is creating this topic
            conn.advisoryLock(
                AdvisoryLockClass.TOPIC_DDL,
                AdvisoryLocks.topicDdlKey(config.topicName)
            )
            try {
                applyTopicDdl(conn, config)
                upsertTopicMetadata(conn, config)
            } finally {
                conn.releaseAdvisoryLock(
                    AdvisoryLockClass.TOPIC_DDL,
                    AdvisoryLocks.topicDdlKey(config.topicName)
                )
            }
        }
    }

    /**
     * Creates a consumer group idempotently.
     *
     * Preconditions: Topic must already exist in pgmq_topics.
     * Postconditions: pgmq_consumer_groups row exists; pgmq_offsets rows
     *                 initialized for all partitions.
     * Initial offset behaviour:
     *   - LATEST: committed_offset = current last_value if sequence has been used,
     *             otherwise last_value - 1
     *   - EARLIEST: committed_offset = -1
     * Idempotency: INSERT ... ON CONFLICT DO NOTHING.
     */
    fun createConsumerGroup(config: ConsumerGroupConfig) {
        connectionManager.withPooledConnection { conn ->
            // Validate topic exists
            val topicExists = conn.prepareStatement(
                "SELECT partition_count FROM pgmq_topics WHERE topic_name = ?"
            ).use { stmt ->
                stmt.setString(1, config.topicName)
                stmt.executeQuery().use { it.next() }
            }
            check(topicExists) {
                "Topic '${config.topicName}' does not exist. Create it first."
            }

            val partitionCount = getPartitionCount(conn, config.topicName)

            conn.autoCommit = false
            try {
                // Insert group row (idempotent)
                conn.prepareStatement("""
                    INSERT INTO pgmq_consumer_groups
                        (group_id, topic_name, initial_offset, rebalance_delay_ms)
                    VALUES (?, ?, ?, ?)
                    ON CONFLICT (group_id) DO NOTHING
                """).use { stmt ->
                    stmt.setString(1, config.groupId)
                    stmt.setString(2, config.topicName)
                    stmt.setString(3, config.initialOffset.name.lowercase())
                    stmt.setInt(4, config.rebalanceDelayMs)
                    stmt.executeUpdate()
                }

                // Initialize offset rows for each partition
                for (p in 0 until partitionCount) {
                    val initialOffset = when (config.initialOffset) {
                        InitialOffset.EARLIEST -> -1L
                        InitialOffset.LATEST -> getSequenceLastValue(conn, config.topicName, p)
                    }
                    conn.prepareStatement("""
                        INSERT INTO pgmq_offsets
                            (group_id, topic_name, partition_num, committed_offset)
                        VALUES (?, ?, ?, ?)
                        ON CONFLICT (group_id, topic_name, partition_num) DO NOTHING
                    """).use { stmt ->
                        stmt.setString(1, config.groupId)
                        stmt.setString(2, config.topicName)
                        stmt.setInt(3, p)
                        stmt.setLong(4, initialOffset)
                        stmt.executeUpdate()
                    }
                }

                conn.commit()
            } catch (e: Exception) {
                conn.rollback()
                throw e
            }
        }
    }

    private fun getSequenceLastValue(conn: java.sql.Connection, topicName: String, partition: Int): Long {
        // PostgreSQL sequence semantics:
        //   - Fresh sequence (never called nextval): last_value = START (1), is_called = false
        //     First nextval() will return 1. So for 'latest' we set committed_offset = 0
        //     (last_value - 1), ensuring the first record produced is visible.
        //   - Used sequence: last_value = last returned value, is_called = true
        //     All offsets up to last_value have been allocated. We set committed_offset = last_value
        //     so consumers only see records with offsets > last_value.
        conn.prepareStatement(
            "SELECT last_value, is_called FROM ${Naming.offsetSequence(topicName, partition)}"
        ).use { stmt ->
            stmt.executeQuery().use { rs ->
                rs.next()
                val lastValue = rs.getLong("last_value")
                val isCalled = rs.getBoolean("is_called")
                return if (isCalled) lastValue else lastValue - 1
            }
        }
    }

    private fun applyTopicDdl(conn: java.sql.Connection, config: TopicConfig) {
        // CREATE TABLE IF NOT EXISTS topic_{name} (...)  PARTITION BY LIST (partition_num)
        // for n in 0 until partitionCount:
        //   CREATE TABLE IF NOT EXISTS topic_{name}_pN PARTITION OF ...
        //   CREATE SEQUENCE IF NOT EXISTS topic_{name}_pN_offset_seq OWNED BY ...
        //   CREATE INDEX IF NOT EXISTS ... USING BRIN (offset)
        //   if compacted: CREATE INDEX IF NOT EXISTS ... (key)
    }

    private fun upsertTopicMetadata(conn: java.sql.Connection, config: TopicConfig) {
        // INSERT INTO pgmq_topics ... ON CONFLICT (topic_name) DO NOTHING
    }

    private fun getPartitionCount(conn: java.sql.Connection, topicName: String): Int {
        conn.prepareStatement(
            "SELECT partition_count FROM pgmq_topics WHERE topic_name = ?"
        ).use { stmt ->
            stmt.setString(1, topicName)
            stmt.executeQuery().use { rs ->
                check(rs.next()) { "Topic '$topicName' not found in pgmq_topics" }
                return rs.getInt(1)
            }
        }
    }
}
```

---

## 5. Producer

### ProducerRecord.kt

```kotlin
package io.jpgmq.producer

data class ProducerRecord(
    val key: ByteArray? = null,
    val value: ByteArray?,          // null = tombstone
    val headers: Map<String, String> = emptyMap()
) {
    init {
        // Callers must not use reserved _otel_ prefix in their headers
        require(headers.keys.none { it.startsWith("_otel_") }) {
            "Header keys with '_otel_' prefix are reserved for trace context propagation"
        }
    }
}
```

### Producer.kt

```kotlin
package io.jpgmq.producer

interface Producer : AutoCloseable {
    /**
     * Produce a single record synchronously.
     * Returns the (partitionNum, offset) of the written record.
     *
     * Throws: IllegalStateException if topic does not exist.
     * Throws: SQLException on database errors (caller should retry).
     */
    suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress

    /**
     * Produce a batch atomically in a single transaction.
     * All records in the batch go to their respective partitions
     * but are committed together. Returns addresses in same order as input.
     *
     * Throws: IllegalStateException if topic does not exist.
     * Throws: SQLException on database errors (entire batch fails, caller should retry).
     */
    suspend fun produceBatch(topicName: String, records: List<ProducerRecord>): List<RecordAddress>
}

data class RecordAddress(val partitionNum: Int, val offset: Long)
```

### ProducerImpl.kt (core write path — raw JDBC)

```kotlin
package io.jpgmq.producer

import io.jpgmq.internal.*
import io.jpgmq.otel.Instrumentation
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.admin.TopicConfig
import java.util.UUID

class ProducerImpl(
    private val connectionManager: ConnectionManager,
    private val instrumentation: Instrumentation,
    private val producerId: String = UUID.randomUUID().toString()
) : Producer {

    // Cache topic configs to avoid repeated lookups
    private val topicConfigCache = ConcurrentHashMap<String, TopicConfig>()

    override suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress {
        val topicConfig = resolveTopicConfig(topicName)
        return connectionManager.withPooledConnection { conn ->
            writeRecord(conn, topicName, record, topicConfig)
        }
    }

    override suspend fun produceBatch(topicName: String, records: List<ProducerRecord>): List<RecordAddress> {
        if (records.isEmpty()) return emptyList()
        val topicConfig = resolveTopicConfig(topicName)
        return connectionManager.withPooledConnection { conn ->
            writeBatch(conn, topicName, records, topicConfig)
        }
    }

    /**
     * Core single-record write path.
     *
     * Transaction boundary:
     *   1. nextval() — auto-commit (non-transactional, sequence advances permanently)
     *   2. INSERT inflight — auto-commit (immediately visible to other sessions)
     *   3. BEGIN TRANSACTION:
     *        INSERT record → [compaction delete] → DELETE inflight
     *      COMMIT
     *   4. On rollback: inflight marker remains, cleaned by retention GC
     *      (eligible after 30s, actual removal depends on retention job interval)
     */
    private fun writeRecord(
        conn: java.sql.Connection,
        topicName: String,
        record: ProducerRecord,
        topicConfig: TopicConfig
    ): RecordAddress {
        val partitionNum = PartitionSelector(topicConfig.partitionCount).select(record.key)

        // Step 1: next offset (non-transactional — sequence advances permanently)
        val offset = nextOffset(conn, topicName, partitionNum)

        // Step 2: inject OTel trace context into headers
        val headersWithCtx = instrumentation.injectTraceContext(record.headers)

        // Step 3: register inflight (auto-commit — MUST be visible to other sessions)
        // conn.autoCommit is true here (default after pool checkout)
        conn.prepareStatement("""
            INSERT INTO pgmq_inflight_offsets
                (topic_name, partition_num, offset, producer_id, acquired_at)
            VALUES (?, ?, ?, ?, now())
        """).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            stmt.setLong(3, offset)
            stmt.setString(4, producerId)
            stmt.executeUpdate()
        }

        // Step 4: main transaction (record insert + compaction + inflight clear)
        conn.autoCommit = false
        try {
            // Insert record
            conn.prepareStatement("""
                INSERT INTO ${Naming.topicTable(topicName)}
                    (partition_num, offset, key, value, headers, produced_at)
                VALUES (?, ?, ?, ?, ?::jsonb, now())
            """).use { stmt ->
                stmt.setInt(1, partitionNum)
                stmt.setLong(2, offset)
                stmt.setBytes(3, record.key)
                stmt.setBytes(4, record.value)
                stmt.setString(5, headersWithCtx.toJsonString())
                stmt.executeUpdate()
            }

            // Inline compaction delete (compacted topics only)
            if (topicConfig.compacted && record.key != null) {
                conn.prepareStatement("""
                    DELETE FROM ${Naming.partitionTable(topicName, partitionNum)}
                    WHERE key = ? AND offset < ?
                """).use { stmt ->
                    stmt.setBytes(1, record.key)
                    stmt.setLong(2, offset)
                    stmt.executeUpdate()
                }
            }

            // Clear inflight marker (part of main tx — disappears on commit)
            conn.prepareStatement("""
                DELETE FROM pgmq_inflight_offsets
                WHERE topic_name = ? AND partition_num = ? AND offset = ?
            """).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, partitionNum)
                stmt.setLong(3, offset)
                stmt.executeUpdate()
            }

            conn.commit()
            return RecordAddress(partitionNum, offset)
        } catch (e: Exception) {
            conn.rollback()
            // Inflight marker remains (was auto-committed in step 3).
            // Retention GC will remove it once it is 30+ seconds old (next retention cycle).
            throw e
        } finally {
            conn.autoCommit = true  // restore for pool return
        }
    }

    /**
     * Batch write path.
     *
     * Inflight strategy: one entry per partition in the batch, using the
     * minimum offset for that partition. This blocks consumers from reading
     * any offset in the batch for that partition until commit.
     */
    private fun writeBatch(
        conn: java.sql.Connection,
        topicName: String,
        records: List<ProducerRecord>,
        topicConfig: TopicConfig
    ): List<RecordAddress> {
        // Step 1: assign partitions and acquire offsets (auto-commit)
        val assignments = records.map { record ->
            val partitionNum = PartitionSelector(topicConfig.partitionCount).select(record.key)
            val offset = nextOffset(conn, topicName, partitionNum)
            Triple(record, partitionNum, offset)
        }

        // Step 2: register one inflight entry per partition (min offset for that partition)
        val minOffsetPerPartition = assignments
            .groupBy { it.second }
            .mapValues { (_, triples) -> triples.minOf { it.third } }

        for ((partitionNum, minOffset) in minOffsetPerPartition) {
            conn.prepareStatement("""
                INSERT INTO pgmq_inflight_offsets
                    (topic_name, partition_num, offset, producer_id, acquired_at)
                VALUES (?, ?, ?, ?, now())
            """).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, partitionNum)
                stmt.setLong(3, minOffset)
                stmt.setString(4, producerId)
                stmt.executeUpdate()
            }
        }

        // Step 3: main transaction
        conn.autoCommit = false
        try {
            val addresses = mutableListOf<RecordAddress>()
            for ((record, partitionNum, offset) in assignments) {
                val headersWithCtx = instrumentation.injectTraceContext(record.headers)

                conn.prepareStatement("""
                    INSERT INTO ${Naming.topicTable(topicName)}
                        (partition_num, offset, key, value, headers, produced_at)
                    VALUES (?, ?, ?, ?, ?::jsonb, now())
                """).use { stmt ->
                    stmt.setInt(1, partitionNum)
                    stmt.setLong(2, offset)
                    stmt.setBytes(3, record.key)
                    stmt.setBytes(4, record.value)
                    stmt.setString(5, headersWithCtx.toJsonString())
                    stmt.executeUpdate()
                }

                if (topicConfig.compacted && record.key != null) {
                    conn.prepareStatement("""
                        DELETE FROM ${Naming.partitionTable(topicName, partitionNum)}
                        WHERE key = ? AND offset < ?
                    """).use { stmt ->
                        stmt.setBytes(1, record.key)
                        stmt.setLong(2, offset)
                        stmt.executeUpdate()
                    }
                }

                addresses.add(RecordAddress(partitionNum, offset))
            }

            // Clear all inflight markers
            for ((partitionNum, minOffset) in minOffsetPerPartition) {
                conn.prepareStatement("""
                    DELETE FROM pgmq_inflight_offsets
                    WHERE topic_name = ? AND partition_num = ? AND offset = ?
                """).use { stmt ->
                    stmt.setString(1, topicName)
                    stmt.setInt(2, partitionNum)
                    stmt.setLong(3, minOffset)
                    stmt.executeUpdate()
                }
            }

            conn.commit()
            return addresses
        } catch (e: Exception) {
            conn.rollback()
            throw e
        } finally {
            conn.autoCommit = true
        }
    }

    private fun nextOffset(conn: java.sql.Connection, topicName: String, partitionNum: Int): Long {
        // nextval is non-transactional — the sequence value is consumed regardless
        // of whether the caller's transaction commits or rolls back.
        conn.prepareStatement(
            "SELECT nextval('${Naming.offsetSequence(topicName, partitionNum)}')"
        ).use { stmt ->
            stmt.executeQuery().use { rs ->
                rs.next()
                return rs.getLong(1)
            }
        }
    }

    private fun resolveTopicConfig(topicName: String): TopicConfig {
        return topicConfigCache.getOrPut(topicName) {
            connectionManager.withPooledConnection { conn ->
                conn.prepareStatement(
                    "SELECT partition_count, compacted, retention_ms FROM pgmq_topics WHERE topic_name = ?"
                ).use { stmt ->
                    stmt.setString(1, topicName)
                    stmt.executeQuery().use { rs ->
                        check(rs.next()) {
                            "Topic '$topicName' does not exist. Call createTopic() first."
                        }
                        TopicConfig(
                            topicName = topicName,
                            partitionCount = rs.getInt("partition_count"),
                            compacted = rs.getBoolean("compacted"),
                            retentionMs = rs.getLong("retention_ms").let { if (rs.wasNull()) null else it }
                        )
                    }
                }
            }
        }
    }

    override fun close() {
        // No resources to release — producer is stateless except for cache
    }
}
```

### BatchAccumulator.kt

```kotlin
package io.jpgmq.producer

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlin.time.Duration

/**
 * Accumulates ProducerRecords and flushes either when:
 *  - maxBatchSize records are buffered, or
 *  - lingerDuration has elapsed since the first record in the current batch
 *
 * Flushed batches are written as a single transaction via produceBatch().
 *
 * Error handling: flush failures are logged and surfaced via the onError callback.
 * The batch is dropped on failure — retry is the caller's responsibility.
 *
 * Lifecycle: runs within the provided CoroutineScope.
 *   - send() adds records to the buffer. Throws if close() has been called.
 *   - close() stops accepting new records, flushes remaining buffered records,
 *     waits for any in-flight flush to complete, then returns.
 *   - close() is a suspending function. Callers who need bounded shutdown
 *     should wrap close() with withTimeout().
 */
class BatchAccumulator(
    private val producer: Producer,
    private val topicName: String,
    private val maxBatchSize: Int = 500,
    private val lingerDuration: Duration = Duration.milliseconds(5),
    private val scope: CoroutineScope,
    private val onError: (Throwable, List<ProducerRecord>) -> Unit = { _, _ -> }
) {
    private val channel = Channel<ProducerRecord>(capacity = Channel.UNLIMITED)
    private val drainJob: Job

    init {
        drainJob = scope.launch { drainLoop() }
    }

    suspend fun send(record: ProducerRecord) = channel.send(record)

    private suspend fun drainLoop() {
        while (isActive) {
            val batch = mutableListOf<ProducerRecord>()
            // Block until first record arrives (or channel is closed)
            val first = channel.receiveCatching().getOrNull() ?: break
            batch.add(first)
            // Drain up to maxBatchSize within lingerDuration window
            val deadline = System.currentTimeMillis() + lingerDuration.inWholeMilliseconds
            while (batch.size < maxBatchSize) {
                val remaining = deadline - System.currentTimeMillis()
                if (remaining <= 0) break
                val next = withTimeoutOrNull(remaining) {
                    channel.receiveCatching().getOrNull()
                }
                if (next == null) break
                batch.add(next)
            }
            runCatching { producer.produceBatch(topicName, batch) }
                .onFailure { e -> onError(e, batch) }
        }
        // Channel closed — drain any remaining records
        val remaining = mutableListOf<ProducerRecord>()
        while (true) {
            val record = channel.receiveCatching().getOrNull() ?: break
            remaining.add(record)
        }
        if (remaining.isNotEmpty()) {
            runCatching { producer.produceBatch(topicName, remaining) }
                .onFailure { e -> onError(e, remaining) }
        }
    }

    /**
     * Stops accepting new records, flushes remaining buffered records,
     * and waits for the drain loop to complete.
     *
     * After close() returns:
     *   - All records that were in the buffer at close time have been
     *     flushed (or reported via onError if flush failed).
     *   - send() will throw ClosedSendChannelException.
     *
     * Callers who need bounded shutdown time should use:
     *   withTimeout(duration) { accumulator.close() }
     */
    suspend fun close() {
        channel.close()
        drainJob.join()
    }
}
```

---

## 6. WatermarkTracker

```kotlin
package io.jpgmq.watermark

import io.jpgmq.internal.Naming
import io.jpgmq.connection.ConnectionManager

class WatermarkTracker(private val connectionManager: ConnectionManager) {

    /**
     * Returns the highest offset safe to read for the given partition.
     *
     * Semantics:
     *   - If any inflight offsets exist: returns MIN(inflight offset) - 1
     *   - If no inflight offsets exist: returns current sequence last_value when
     *     is_called is true, otherwise last_value - 1
     *
     * Edge cases:
     *   - Empty partition (no records ever produced): returns last_value - 1
     *     (0 for the default START WITH 1 sequence).
     *   - Stale inflight marker (producer crashed): returns MIN(stale) - 1,
     *     which temporarily blocks reads. GC removes entries older than 30s
     *     on the next retention job cycle (worst case ~90s with defaults).
     *
     * This query runs on the consumer's pinned connection.
     */
    fun safeWatermark(conn: java.sql.Connection, topicName: String, partitionNum: Int): Long {
        conn.prepareStatement("""
            SELECT COALESCE(
                (SELECT MIN("offset") - 1 FROM pgmq_inflight_offsets
                 WHERE topic_name = ? AND partition_num = ?),
                (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END
                 FROM ${Naming.offsetSequence(topicName, partitionNum)})
            )
        """).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            stmt.executeQuery().use { rs ->
                rs.next()
                return rs.getLong(1)
            }
        }
    }
}
```

---

## 7. Consumer

### ConsumerConfig.kt

```kotlin
package io.jpgmq.consumer

data class ConsumerConfig(
    val groupId: String,
    val topicName: String,
    val pollTimeoutMs: Long = 1000,
    val maxRecordsPerPartition: Int = 500,
    val heartbeatIntervalMs: Long = 3_000,
    val sessionTimeoutMs: Long = 10_000
)
```

### ConsumerRecord.kt

```kotlin
package io.jpgmq.consumer

data class ConsumerRecord(
    val topicName: String,
    val partitionNum: Int,
    val offset: Long,
    val key: ByteArray?,
    val value: ByteArray?,      // null = tombstone
    val headers: Map<String, String>,  // _otel_ keys are stripped
    val producedAt: java.time.Instant
)
```

### Consumer.kt

```kotlin
package io.jpgmq.consumer

interface Consumer : AutoCloseable {
    /**
     * Poll for records across all assigned partitions.
     * Returns when at least one record is available or pollTimeoutMs
     * (from ConsumerConfig) elapses.
     * Returns empty list during rebalance (status = 'joining').
     */
    suspend fun poll(): List<ConsumerRecord>

    /**
     * Commit the given offset as the last processed offset for a partition.
     * Callers pass the offset of the last record in the processed batch.
     *
     * Monotonicity: committing an offset <= the current committed offset
     * is a silent no-op. Committed offsets only move forward.
     */
    suspend fun commit(partitionNum: Int, offset: Long)

    /**
     * Commit offsets for multiple partitions atomically (single transaction).
     */
    suspend fun commitAll(offsets: Map<Int, Long>)

    /**
     * Returns current lag (watermark - committed_offset) per assigned partition.
     */
    suspend fun lag(): Map<Int, Long>

    /**
     * Returns the set of currently assigned partitions.
     */
    fun assignedPartitions(): Set<Int>
}
```

### PartitionFetcher.kt (raw JDBC hot path)

```kotlin
package io.jpgmq.consumer

import io.jpgmq.internal.Naming
import io.jpgmq.watermark.WatermarkTracker
import io.jpgmq.otel.Instrumentation

/**
 * Fetches records from a single partition using a pinned connection.
 * The pinned connection holds the partition's advisory lock.
 *
 * Lifecycle: created when a partition is assigned, destroyed when revoked.
 */
class PartitionFetcher(
    private val pinnedConn: java.sql.Connection,
    private val topicName: String,
    private val partitionNum: Int,
    private val watermarkTracker: WatermarkTracker,
    private val offsetStore: OffsetStore,
    private val instrumentation: Instrumentation,
    private val groupId: String
) {
    /**
     * Fetch up to maxRecords from this partition, starting after committed offset.
     *
     * Returns empty list if:
     *   - watermark <= committed offset (no new safe records)
     *   - partition is empty
     */
    fun fetch(maxRecords: Int): List<ConsumerRecord> {
        val committedOffset = offsetStore.getCommitted(groupId, topicName, partitionNum)
        val watermark = watermarkTracker.safeWatermark(pinnedConn, topicName, partitionNum)

        if (watermark <= committedOffset) return emptyList()

        val records = mutableListOf<ConsumerRecord>()

        pinnedConn.prepareStatement("""
            SELECT partition_num, offset, key, value, headers, produced_at
            FROM ${Naming.partitionTable(topicName, partitionNum)}
            WHERE offset > ?
              AND offset <= ?
            ORDER BY offset
            LIMIT ?
        """).use { stmt ->
            stmt.setLong(1, committedOffset)
            stmt.setLong(2, watermark)
            stmt.setInt(3, maxRecords)
            stmt.executeQuery().use { rs ->
                while (rs.next()) {
                    val allHeaders = rs.getString("headers")
                        ?.let { parseHeaders(it) } ?: emptyMap()

                    // Restore OTel trace context for consumer span creation
                    instrumentation.extractTraceContext(allHeaders)

                    records.add(ConsumerRecord(
                        topicName    = topicName,
                        partitionNum = rs.getInt("partition_num"),
                        offset       = rs.getLong("offset"),
                        key          = rs.getBytes("key"),
                        value        = rs.getBytes("value"),
                        headers      = allHeaders.filterKeys { !it.startsWith("_otel_") },
                        producedAt   = rs.getTimestamp("produced_at").toInstant()
                    ))
                }
            }
        }

        instrumentation.recordConsumerLag(
            groupId, topicName, partitionNum,
            watermark - (records.lastOrNull()?.offset ?: committedOffset)
        )

        return records
    }
}
```

### OffsetStore.kt

```kotlin
package io.jpgmq.consumer

import io.jpgmq.connection.ConnectionManager

/**
 * Reads and writes committed offsets for consumer groups.
 *
 * Invariants:
 *   - committed_offset is monotonically non-decreasing per (group, topic, partition).
 *   - Rows are pre-created by createConsumerGroup() with correct initial values.
 *   - Committing an offset <= current committed_offset is a no-op (not an error).
 */
class OffsetStore(private val connectionManager: ConnectionManager) {

    /**
     * Returns the committed offset for the given group/topic/partition.
     * This value was set at group creation time:
     *   - 'latest' groups: set to sequence last_value at creation time
     *   - 'earliest' groups: set to -1
     *
     * Throws if no row exists (indicates group was not properly created).
     */
    fun getCommitted(groupId: String, topicName: String, partitionNum: Int): Long {
        return connectionManager.withPooledConnection { conn ->
            conn.prepareStatement("""
                SELECT committed_offset FROM pgmq_offsets
                WHERE group_id = ? AND topic_name = ? AND partition_num = ?
            """).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, topicName)
                stmt.setInt(3, partitionNum)
                stmt.executeQuery().use { rs ->
                    check(rs.next()) {
                        "No offset row for group=$groupId, topic=$topicName, partition=$partitionNum. " +
                        "Was createConsumerGroup() called?"
                    }
                    rs.getLong("committed_offset")
                }
            }
        }
    }

    /**
     * Commit offset for a single partition.
     * If the provided offset is <= the current committed_offset, this is a no-op
     * (the UPDATE's WHERE clause ensures monotonicity without raising an error).
     */
    fun commit(groupId: String, topicName: String, partitionNum: Int, offset: Long) {
        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement("""
                UPDATE pgmq_offsets
                SET committed_offset = ?, updated_at = now()
                WHERE group_id = ? AND topic_name = ? AND partition_num = ?
                  AND committed_offset <= ?
            """).use { stmt ->
                stmt.setLong(1, offset)
                stmt.setString(2, groupId)
                stmt.setString(3, topicName)
                stmt.setInt(4, partitionNum)
                stmt.setLong(5, offset)  // monotonicity guard
                stmt.executeUpdate()
            }
        }
    }

    /**
     * Commit offsets for multiple partitions in a single transaction.
     */
    fun commitAll(groupId: String, topicName: String, offsets: Map<Int, Long>) {
        connectionManager.withPooledConnection { conn ->
            conn.autoCommit = false
            try {
                for ((partitionNum, offset) in offsets) {
                    conn.prepareStatement("""
                        UPDATE pgmq_offsets
                        SET committed_offset = ?, updated_at = now()
                        WHERE group_id = ? AND topic_name = ? AND partition_num = ?
                          AND committed_offset <= ?
                    """).use { stmt ->
                        stmt.setLong(1, offset)
                        stmt.setString(2, groupId)
                        stmt.setString(3, topicName)
                        stmt.setInt(4, partitionNum)
                        stmt.setLong(5, offset)
                        stmt.executeUpdate()
                    }
                }
                conn.commit()
            } catch (e: Exception) {
                conn.rollback()
                throw e
            } finally {
                conn.autoCommit = true
            }
        }
    }
}
```

---

## 8. RebalanceCoordinator

```kotlin
package io.jpgmq.rebalance

import io.jpgmq.internal.*
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.admin.ConsumerGroupConfig
import kotlinx.coroutines.*

enum class MemberStatus { JOINING, STABLE, LEAVING }

class RebalanceCoordinator(
    private val memberId: String,
    private val groupId: String,
    private val topicName: String,
    private val partitionCount: Int,
    private val connectionManager: ConnectionManager,
    private val scope: CoroutineScope
) {
    @Volatile var currentEpoch: Int = 0
        private set

    @Volatile var assignedPartitions: Set<Int> = emptySet()
        private set

    @Volatile var status: MemberStatus = MemberStatus.JOINING
        private set

    /**
     * Join the consumer group.
     * 1. Insert membership row (status='joining')
     * 2. Wait rebalance_delay_ms to allow concurrent joiners
     * 3. Attempt to become rebalance coordinator and run assignment
     *
     * After this method returns, assignedPartitions is populated.
     */
    suspend fun join(config: ConsumerGroupConfig) {
        insertMembership()
        delay(config.rebalanceDelayMs.toLong())
        runRebalance()
    }

    /**
     * Execute a rebalance round. Acquires the rebalance advisory lock (blocking),
     * computes new assignments, and writes them.
     *
     * Visibility: internal — called by both join() and MembershipHeartbeat
     * when stale members are detected.
     *
     * Concurrency: the blocking advisory lock ensures only one instance executes
     * a rebalance at any time for a given (group, topic). Other callers wait.
     *
     * Edge case: if no active members exist (all left or crashed), the rebalance
     * clears all assignments. This is correct — no consumers means no assignments.
     */
    internal suspend fun runRebalance() {
        val lockKey = AdvisoryLocks.rebalanceKey(groupId, topicName)
        connectionManager.withPooledConnection { conn ->
            conn.advisoryLock(AdvisoryLockClass.REBALANCE, lockKey)
            try {
                val members = fetchActiveMembers(conn)
                val currentAssignments = fetchCurrentAssignments(conn)
                val newAssignments = if (members.isEmpty()) {
                    emptyMap()  // no members → clear all assignments
                } else {
                    stickyRoundRobin(members, currentAssignments, partitionCount)
                }
                val newEpoch = writeAssignments(conn, newAssignments)
                setAllMembersStable(conn, members, newEpoch)
                currentEpoch = newEpoch
            } finally {
                conn.releaseAdvisoryLock(AdvisoryLockClass.REBALANCE, lockKey)
            }
        }
        applyMyAssignment()
    }

    /**
     * Called by MembershipHeartbeat when it detects that the DB epoch
     * has advanced past the local epoch (another member ran a rebalance).
     * Re-reads assignments and adjusts partition ownership.
     */
    internal fun applyNewAssignment(newEpoch: Int) {
        currentEpoch = newEpoch
        applyMyAssignment()
    }

    /**
     * Sticky round-robin assignment algorithm.
     *
     * Precondition: members is non-empty (caller guards against empty).
     *
     * Rules:
     * 1. Keep existing (member -> partition) pairs where the member is still active.
     * 2. Collect all freed partitions (member left or new partitions).
     * 3. Sort members by current assignment count (ascending).
     * 4. Distribute freed partitions round-robin to least-loaded members.
     *
     * Result: each partition is assigned to exactly one active member.
     */
    internal fun stickyRoundRobin(
        members: List<String>,
        current: Map<Int, String>,       // partitionNum -> memberId
        partitionCount: Int
    ): Map<Int, String> {
        require(members.isNotEmpty()) { "stickyRoundRobin requires at least one member" }
        val result = mutableMapOf<Int, String>()
        val memberSet = members.toSet()

        // Keep existing valid assignments
        for ((partition, member) in current) {
            if (member in memberSet) result[partition] = member
        }

        // Distribute freed partitions
        val unassigned = (0 until partitionCount).filter { it !in result }
        val sortedMembers = members.sortedBy { m -> result.values.count { it == m } }
        unassigned.forEachIndexed { i, partition ->
            result[partition] = sortedMembers[i % sortedMembers.size]
        }

        return result
    }

    /**
     * Apply my assignment: acquire partition advisory locks for each
     * assigned partition. Update assignedPartitions and status.
     *
     * Partition advisory locks are session-scoped on pinned connections.
     *
     * Lifecycle:
     * 1. Read new assignments for this memberId from pgmq_partition_assignments
     * 2. Release advisory locks for partitions no longer assigned (revoked)
     * 3. Acquire advisory locks for newly assigned partitions (pinned connections)
     * 4. Stop PartitionFetcher/RetentionJob for revoked partitions
     * 5. Start PartitionFetcher/RetentionJob for new partitions
     * 6. Update assignedPartitions and status = STABLE
     */
    private fun applyMyAssignment() {
        // Read pgmq_partition_assignments for this memberId
        // Compare with current assignedPartitions
        // Release locks for revoked, acquire locks for new
        // Start/stop PartitionFetcher and RetentionJob accordingly
        status = MemberStatus.STABLE
    }

    /**
     * Graceful leave. Releases all resources and triggers immediate rebalance.
     */
    suspend fun leave() {
        status = MemberStatus.LEAVING
        releasePartitionLocks()   // stops PartitionFetchers and RetentionJobs
        deleteMembership()
        runRebalance()            // immediate, no delay
    }

    private fun insertMembership() {
        // INSERT INTO pgmq_group_members (group_id, member_id, status)
        // VALUES (?, ?, 'joining')
    }

    private fun deleteMembership() {
        // DELETE FROM pgmq_group_members WHERE group_id = ? AND member_id = ?
    }

    private fun releasePartitionLocks() {
        // Release all partition advisory locks on pinned connections
        // Close pinned connections
    }

    private fun fetchActiveMembers(conn: java.sql.Connection): List<String> {
        // SELECT member_id FROM pgmq_group_members
        // WHERE group_id = ? AND status IN ('joining', 'stable')
        TODO()
    }

    private fun fetchCurrentAssignments(conn: java.sql.Connection): Map<Int, String> {
        // SELECT partition_num, member_id FROM pgmq_partition_assignments
        // WHERE group_id = ? AND topic_name = ?
        TODO()
    }

    private fun writeAssignments(conn: java.sql.Connection, assignments: Map<Int, String>): Int {
        // DELETE FROM pgmq_partition_assignments WHERE group_id = ? AND topic_name = ?
        // INSERT new assignment rows with incremented epoch
        // Returns the new epoch value
        TODO()
    }

    private fun setAllMembersStable(conn: java.sql.Connection, members: List<String>, epoch: Int) {
        // UPDATE pgmq_consumer_groups SET rebalance_epoch = ? WHERE group_id = ?
        // UPDATE pgmq_group_members SET status = 'stable' WHERE group_id = ?
        TODO()
    }
}
```

### MembershipHeartbeat.kt

```kotlin
package io.jpgmq.rebalance

import io.jpgmq.connection.ConnectionManager
import kotlinx.coroutines.*

/**
 * Background coroutine that:
 * 1. Periodically updates this member's heartbeat timestamp.
 * 2. Checks for epoch changes (triggers assignment re-application).
 * 3. Scans for stale members (heartbeat older than session_timeout_ms).
 * 4. Triggers rebalance if stale members are found.
 *
 * Lifecycle: started when consumer joins a group, cancelled on leave/close.
 * Runs within the library's CoroutineScope.
 */
class MembershipHeartbeat(
    private val memberId: String,
    private val groupId: String,
    private val coordinator: RebalanceCoordinator,
    private val connectionManager: ConnectionManager,
    private val heartbeatIntervalMs: Long = 3_000,
    private val sessionTimeoutMs: Long = 10_000,
    private val scope: CoroutineScope
) {
    fun start(): Job = scope.launch {
        while (isActive) {
            delay(heartbeatIntervalMs)
            updateHeartbeat()
            checkEpochChange()
            checkForStaleMembers()
        }
    }

    private fun updateHeartbeat() {
        connectionManager.withPooledConnection { conn ->
            conn.prepareStatement("""
                UPDATE pgmq_group_members SET heartbeat_at = now()
                WHERE group_id = ? AND member_id = ?
            """).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.executeUpdate()
            }
        }
    }

    /**
     * Epoch-based rebalance detection. Compares the member's local epoch
     * against the DB epoch. If DB epoch > local epoch, a rebalance has
     * occurred that this member was not the coordinator for.
     * Triggers re-application of assignments.
     */
    private suspend fun checkEpochChange() {
        val dbEpoch = connectionManager.withPooledConnection { conn ->
            conn.prepareStatement("""
                SELECT rebalance_epoch FROM pgmq_consumer_groups
                WHERE group_id = ?
            """).use { stmt ->
                stmt.setString(1, groupId)
                stmt.executeQuery().use { rs ->
                    if (rs.next()) rs.getInt(1) else 0
                }
            }
        }
        if (dbEpoch > coordinator.currentEpoch) {
            coordinator.applyNewAssignment(dbEpoch)
        }
    }

    /**
     * Detect and remove stale members, then trigger rebalance.
     *
     * Concurrency note: multiple members may detect the same stale member
     * concurrently. The rebalance advisory lock in runRebalance() serializes
     * the actual rebalance execution. Redundant deletions of already-deleted
     * members are harmless (DELETE WHERE ... returns 0 rows).
     *
     * Safety: the DELETE explicitly excludes the current member to prevent
     * self-eviction in case of a temporarily delayed heartbeat.
     */
    private suspend fun checkForStaleMembers() {
        val staleCount = connectionManager.withPooledConnection { conn ->
            conn.prepareStatement("""
                SELECT count(*) FROM pgmq_group_members
                WHERE group_id = ?
                  AND member_id != ?
                  AND heartbeat_at < now() - make_interval(secs => ? / 1000.0)
            """).use { stmt ->
                stmt.setString(1, groupId)
                stmt.setString(2, memberId)
                stmt.setDouble(3, sessionTimeoutMs.toDouble())
                stmt.executeQuery().use { rs ->
                    rs.next()
                    rs.getInt(1)
                }
            }
        }

        if (staleCount > 0) {
            // Delete stale members (explicitly excluding self)
            connectionManager.withPooledConnection { conn ->
                conn.prepareStatement("""
                    DELETE FROM pgmq_group_members
                    WHERE group_id = ?
                      AND member_id != ?
                      AND heartbeat_at < now() - make_interval(secs => ? / 1000.0)
                """).use { stmt ->
                    stmt.setString(1, groupId)
                    stmt.setString(2, memberId)
                    stmt.setDouble(3, sessionTimeoutMs.toDouble())
                    stmt.executeUpdate()
                }
            }
            coordinator.runRebalance()
        }
    }
}
```

---

## 9. RetentionJob

```kotlin
package io.jpgmq.retention

import io.jpgmq.internal.*
import io.jpgmq.admin.TopicConfig
import io.jpgmq.connection.ConnectionManager
import kotlinx.coroutines.*

/**
 * Background job that runs retention cleanup for a single partition.
 *
 * Lifecycle:
 *   - Started by the consumer assigned to this partition.
 *   - Elected via advisory lock (class=4) so only one instance runs per partition.
 *   - If advisory lock cannot be acquired, the job exits immediately (another
 *     instance holds it).
 *   - Stopped when the consumer is revoked from this partition or shuts down.
 *
 * Responsibilities:
 *   - Non-compacted topics: delete records older than retention_ms.
 *   - Compacted topics: delete tombstones older than retention_ms.
 *   - All topics: delete abandoned inflight entries older than 30 seconds.
 */
class RetentionJob(
    private val topicName: String,
    private val partitionNum: Int,
    private val topicConfig: TopicConfig,
    private val connectionManager: ConnectionManager,
    private val intervalMs: Long = 60_000,
    private val scope: CoroutineScope
) {
    fun start(): Job? {
        val lockKey = AdvisoryLocks.retentionKey(topicName, partitionNum)
        val conn = connectionManager.acquirePinnedConnection()
        val acquired = conn.tryAdvisoryLock(AdvisoryLockClass.RETENTION, lockKey)
        if (!acquired) {
            connectionManager.releasePinnedConnection(conn)
            return null
        }

        return scope.launch {
            try {
                while (isActive) {
                    delay(intervalMs)
                    runRetention(conn)
                    cleanupInflight(conn)
                }
            } finally {
                try {
                    conn.releaseAdvisoryLock(AdvisoryLockClass.RETENTION, lockKey)
                } finally {
                    connectionManager.releasePinnedConnection(conn)
                }
            }
        }
    }

    private fun runRetention(conn: java.sql.Connection) {
        val retentionMs = topicConfig.retentionMs ?: return  // no retention configured
        if (retentionMs <= 0) return
        val sql = if (topicConfig.compacted) {
            // Tombstones only
            """DELETE FROM ${Naming.partitionTable(topicName, partitionNum)}
               WHERE value IS NULL
                 AND produced_at < now() - make_interval(secs => $retentionMs / 1000.0)"""
        } else {
            """DELETE FROM ${Naming.partitionTable(topicName, partitionNum)}
               WHERE produced_at < now() - make_interval(secs => $retentionMs / 1000.0)"""
        }
        conn.createStatement().use { it.executeUpdate(sql) }
    }

    /**
     * Clean up abandoned inflight entries. These occur when a producer
     * crashes after registering an inflight marker but before committing.
     * The 30-second threshold is conservative — any legitimate produce
     * transaction should complete well within this window.
     *
     * Always runs regardless of whether retention_ms is configured.
     */
    private fun cleanupInflight(conn: java.sql.Connection) {
        conn.prepareStatement("""
            DELETE FROM pgmq_inflight_offsets
            WHERE topic_name = ? AND partition_num = ?
              AND acquired_at < now() - interval '30 seconds'
        """).use { stmt ->
            stmt.setString(1, topicName)
            stmt.setInt(2, partitionNum)
            stmt.executeUpdate()
        }
    }
}
```

---

## 10. OTel Instrumentation

```kotlin
package io.jpgmq.otel

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.trace.Tracer
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.context.propagation.TextMapPropagator

/**
 * Manages all OpenTelemetry instrumentation for jpgmq.
 *
 * Metrics emitted:
 *   - jpgmq.producer.latency_ms (histogram): end-to-end produce time
 *   - jpgmq.producer.batch_size (histogram): records per batch flush
  *   - jpgmq.consumer.lag (histogram): watermark - committed_offset per partition
 *   - jpgmq.consumer.poll_latency_ms (histogram): time spent in poll()
 *   - jpgmq.rebalance.count (counter): number of rebalance rounds executed
 *
 * Trace context propagation:
 *   - Uses W3C Trace Context format (traceparent + tracestate).
 *   - Stored in headers JSONB with _otel_ prefix to avoid collision.
 *   - Producer injects, consumer extracts and creates child span.
 */
class Instrumentation(private val otel: OpenTelemetry) {
    private val tracer: Tracer = otel.getTracer("io.jpgmq", "1.0.0")
    private val meter: Meter  = otel.getMeter("io.jpgmq")
    private val propagator: TextMapPropagator = otel.propagators.textMapPropagator

    // Metrics
    val producerLatency  = meter.histogramBuilder("jpgmq.producer.latency_ms").build()
    val batchSize        = meter.histogramBuilder("jpgmq.producer.batch_size").ofLongs().build()
    val consumerLag      = meter.histogramBuilder("jpgmq.consumer.lag").ofLongs().build()
    val pollLatency      = meter.histogramBuilder("jpgmq.consumer.poll_latency_ms").build()
    val rebalanceCounter = meter.counterBuilder("jpgmq.rebalance.count").build()

    /**
     * Inject current OTel trace context into message headers.
     * Keys are prefixed with "_otel_" to namespace them:
     *   traceparent → _otel_traceparent
     *   tracestate  → _otel_tracestate
     */
    fun injectTraceContext(headers: Map<String, String>): Map<String, String> {
        val mutable = headers.toMutableMap()
        propagator.inject(io.opentelemetry.context.Context.current(), mutable) { map, k, v ->
            map["_otel_$k"] = v
        }
        return mutable
    }

    /**
     * Extract OTel trace context from message headers.
     * Strips the "_otel_" prefix before passing to the propagator.
     */
    fun extractTraceContext(headers: Map<String, String>): io.opentelemetry.context.Context {
        return propagator.extract(
            io.opentelemetry.context.Context.current(),
            headers
        ) { map, key -> map["_otel_$key"] }
    }

    fun recordConsumerLag(groupId: String, topicName: String, partitionNum: Int, lag: Long) {
        consumerLag.record(lag, io.opentelemetry.api.common.Attributes.of(
            io.opentelemetry.api.common.AttributeKey.stringKey("group_id"), groupId,
            io.opentelemetry.api.common.AttributeKey.stringKey("topic"), topicName,
            io.opentelemetry.api.common.AttributeKey.longKey("partition"), partitionNum.toLong()
        ))
    }
}
```

---

## 11. Entry Point

```kotlin
package io.jpgmq

import io.jpgmq.admin.*
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.consumer.*
import io.jpgmq.otel.Instrumentation
import io.jpgmq.producer.*
import kotlinx.coroutines.*

/**
 * Main entry point for jpgmq. Created via Builder pattern.
 *
 * Lifecycle:
 *   1. Caller creates via Builder.build()
 *   2. build() applies Flyway migrations (metadata tables only)
 *   3. Caller creates topics and consumer groups explicitly
 *   4. Caller creates producers and consumers
 *   5. Caller calls close() to release all resources
 *
 * Thread safety: JpgmqClient is thread-safe. Producers and consumers
 * created from it can be used from any thread/coroutine.
 */
class JpgmqClient private constructor(
    internal val connectionManager: ConnectionManager,
    internal val topicAdmin: TopicAdmin,
    internal val instrumentation: Instrumentation,
    internal val scope: CoroutineScope
) : AutoCloseable {

    /**
     * Create a topic. Idempotent — safe to call multiple times.
     * Must be called before any producer or consumer references this topic.
     */
    fun createTopic(config: TopicConfig) = topicAdmin.createTopic(config)

    /**
     * Create a consumer group. Idempotent — safe to call multiple times.
     * The topic must already exist.
     * For 'latest' groups: initializes committed offsets to current sequence values.
     * For 'earliest' groups: initializes committed offsets to -1.
     */
    fun createConsumerGroup(config: ConsumerGroupConfig) =
        topicAdmin.createConsumerGroup(config)

    /**
     * Create a new producer instance.
     * Producers are lightweight and can be shared across coroutines.
     */
    fun producer(): Producer = ProducerImpl(connectionManager, instrumentation)

    /**
     * Create a new consumer instance for the given group and topic.
     * Both group and topic must already exist.
     * The consumer immediately begins the join/rebalance flow.
     */
    fun consumer(config: ConsumerConfig): Consumer =
        ConsumerImpl(config, connectionManager, instrumentation, scope)

    /**
     * Release all resources. Cancels the internal CoroutineScope (which stops
     * heartbeat loops, retention jobs, and any running BatchAccumulator drain loops)
     * and closes the connection pool.
     *
     * Lifecycle ordering: callers should close Consumers and BatchAccumulators
     * BEFORE calling this method to allow graceful drain and clean rebalance.
     * If close() is called without closing child resources first, background
     * coroutines are cancelled non-cooperatively.
     */
    override fun close() {
        scope.cancel()
        connectionManager.close()
    }

    class Builder {
        private var dataSource: javax.sql.DataSource? = null
        private var openTelemetry: io.opentelemetry.api.OpenTelemetry =
            io.opentelemetry.api.GlobalOpenTelemetry.get()
        private var coroutineScope: CoroutineScope? = null

        fun dataSource(ds: javax.sql.DataSource) = apply { dataSource = ds }
        fun openTelemetry(otel: io.opentelemetry.api.OpenTelemetry) =
            apply { openTelemetry = otel }
        fun coroutineScope(scope: CoroutineScope) = apply { coroutineScope = scope }

        /**
         * Build the client.
         *
         * Side effects:
         *   - Creates an internal HikariCP connection pool from the provided DataSource.
         *   - Runs Flyway migrations (metadata tables only) — idempotent, lock-guarded.
         *
         * Requires: dataSource must be set.
         */
        fun build(): JpgmqClient {
            val ds = requireNotNull(dataSource) { "DataSource must be provided" }
            val scope = coroutineScope
                ?: CoroutineScope(SupervisorJob() + Dispatchers.IO)
            val connMgr = ConnectionManager(ds)
            connMgr.applyMigrations()   // Flyway — idempotent, metadata tables only
            val instrumentation = Instrumentation(openTelemetry)
            val admin = TopicAdmin(connMgr)
            return JpgmqClient(connMgr, admin, instrumentation, scope)
        }
    }
}
```

---

## 12. Test Architecture

### Docker Compose Setup

**docker/docker-compose.yml:**
```yaml
version: "3.9"

services:
  postgres:
    build:
      context: ./postgres
    image: jpgmq-postgres:test
    environment:
      POSTGRES_DB: jpgmq_test
      POSTGRES_USER: jpgmq
    ports:
      - "5433:5432"
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U jpgmq -d jpgmq_test"]
      interval: 2s
      timeout: 5s
      retries: 10
    tmpfs:
      - /var/lib/postgresql/data   # in-memory for test speed
```

**docker/postgres/Dockerfile:**
```dockerfile
FROM postgres:17-alpine

# Tune for test throughput (not production safety)
RUN echo "fsync = off"                  >> /etc/postgresql/postgresql.conf && \
    echo "synchronous_commit = off"     >> /etc/postgresql/postgresql.conf && \
    echo "full_page_writes = off"       >> /etc/postgresql/postgresql.conf
```

The `fsync = off` and `synchronous_commit = off` settings make integration tests significantly faster by removing WAL flush overhead. These settings are only for the test container — never for production.

**scripts/test-up.sh:**
```bash
#!/usr/bin/env bash
set -e
cd "$(dirname "$0")/../docker"
docker compose up -d
echo "Waiting for Postgres to be ready..."
until docker compose exec postgres pg_isready -U jpgmq -d jpgmq_test; do
    sleep 1
done
echo "Postgres ready."
```

### Test DataSource Helper

```kotlin
package io.jpgmq.test

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource

object TestDataSource {
    val instance: HikariDataSource by lazy {
        HikariDataSource(HikariConfig().apply {
            jdbcUrl = System.getenv("JPGMQ_TEST_JDBC_URL")
                ?: "jdbc:postgresql://localhost:5433/jpgmq_test"
            maximumPoolSize = 20
        })
    }
}
```

### Test Categories

**Unit tests** (no Docker required — use mocks or in-process logic):
- `BatchAccumulatorTest` — verifies linger/count flushing behaviour using a mock producer, graceful close flushes remaining records.
- `PartitionSelectorTest` — verifies Murmur3 distribution, null-key randomness, and negative modulo handling.
- `StickyRoundRobinTest` — verifies rebalance assignment logic in isolation (existing members retained, freed partitions distributed evenly, empty member list handled by caller).
- `NamingTest` — verifies table/sequence name generation and validation regex.
- `OffsetStoreTest` — verifies monotonicity guard (backward commit is no-op), error on missing row.

**Integration tests** (require Docker Compose Postgres):
- `TopicAdminIntegrationTest` — create topic, idempotency, concurrent creation (blocking lock), consumer group creation with 'latest'/'earliest' initial offsets (including empty-partition edge case).
- `ProducerIntegrationTest` — single write, batch write, compaction delete, tombstone, inflight watermark visibility (verify inflight entry is visible to separate connection during produce).
- `WatermarkTrackerIntegrationTest` — watermark with no inflights, with inflights, with abandoned inflights after GC.
- `ConsumerIntegrationTest` — poll from earliest/latest, commit, resume after restart, lag API, poll timeout behaviour.
- `RebalanceCoordinatorIntegrationTest` — join, sticky assignment, graceful leave, crash recovery (kill connection), concurrent stale-member detection, epoch-based assignment propagation to non-coordinator members.
- `RetentionJobIntegrationTest` — standard retention, tombstone retention, inflight GC, advisory lock election (only one instance runs).

**End-to-end tests** (multi-instance simulation, require Docker Compose):
- `ProducerConsumerE2ETest` — produce N records, consume and commit, verify all received in order.
- `CompactionE2ETest` — produce multiple versions of same key, verify consumer sees only latest value.
- `RebalanceE2ETest` — start 3 consumers, verify even partition distribution; kill one, verify rebalance and reassignment.
- `DistributedTracingE2ETest` — produce with active OTel span, consume, verify extracted context matches producer's trace ID.

### Test Conventions

- Each integration test creates a fresh topic with a unique name (UUID suffix) to avoid state bleed between tests.
- `@BeforeEach` calls `JpgmqClient.Builder().dataSource(TestDataSource.instance).build()`.
- `@AfterEach` drops the test topic tables and deletes metadata rows, or relies on unique topic names.
- E2E tests that simulate crashes use `conn.close()` on the pinned connection directly.
- All integration tests are tagged `@Tag("integration")` and excluded from the default Gradle `test` task.
- A separate `integrationTest` task runs them: `./gradlew integrationTest` (requires compose to be up).
- Unit tests run via the default `./gradlew test` task and require no infrastructure.

---

## 13. build.gradle.kts (dependency summary)

```kotlin
dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.9.0")
    implementation("com.zaxxer:HikariCP:5.1.0")
    implementation("org.flywaydb:flyway-core:10.21.0")
    implementation("org.flywaydb:flyway-database-postgresql:10.21.0")
    implementation("org.postgresql:postgresql:42.7.4")
    implementation("com.google.guava:guava:33.3.1-jre")   // Murmur3
    implementation("io.opentelemetry:opentelemetry-api:1.38.0")
    implementation("io.opentelemetry:opentelemetry-sdk:1.38.0")
    implementation("org.slf4j:slf4j-api:2.0.16")

    testImplementation("org.junit.jupiter:junit-jupiter:5.11.3")
    testImplementation("io.mockk:mockk:1.13.13")
    testRuntimeOnly("ch.qos.logback:logback-classic:1.5.12")
}
```

---

## 14. Invariants and Concurrency Contracts

This section enumerates key invariants that MUST hold for correctness.

### Offset Invariants
- Offsets within a partition are monotonically increasing (but may have gaps due to rolled-back transactions).
- `committed_offset` per (group, topic, partition) is monotonically non-decreasing. Backward commits are silently ignored.
- A consumer never reads records with `offset > watermark`.
- A consumer never reads records with `offset <= committed_offset`.
- Sequences use START WITH 1. The first offset ever produced in a partition is 1.

### Inflight Watermark Invariants
- The inflight INSERT is auto-committed BEFORE the main produce transaction begins.
- The inflight DELETE is inside the main produce transaction.
- A stale inflight entry (producer crash) blocks consumer reads for at most `inflight_gc_threshold + retention_interval` (default: ~90 seconds). The 30-second GC threshold alone is NOT the worst-case blocking time — it must also wait for the next retention job cycle.
- The inflight GC threshold (30s) must exceed the longest expected transaction duration by a safe margin.

### Advisory Lock Invariants
- A partition advisory lock is held for the entire lifetime of a consumer's assignment to that partition.
- The lock is session-scoped: connection close automatically releases it.
- Only one consumer per group holds a given partition lock at any time.
- The rebalance lock is a blocking advisory lock, held only during the rebalance computation (seconds, not minutes).
- The topic DDL lock is a blocking advisory lock, held only during DDL application (brief).

### Connection Invariants
- Pinned connections are never returned to the HikariCP pool.
- Pinned connections are closed on: graceful leave, rebalance revocation, or connection error detection.
- Pooled connections are always returned to the pool (via try/finally or use{}).
- The HikariCP pool size does not account for pinned connections (they are separate).

### Rebalance Invariants
- Only one rebalance executes at a time per (group, topic), enforced by blocking advisory lock.
- The rebalance epoch increments on each completed rebalance and is written to `pgmq_consumer_groups.rebalance_epoch`.
- Members with status='joining' pause fetching until status becomes 'stable'.
- Stale member detection uses server-side `now()` to avoid clock skew issues.
- Stale member deletion ALWAYS excludes the detecting member (prevents self-eviction).
- Non-coordinator members detect assignment changes via epoch comparison during heartbeat (convergence bounded by one heartbeat interval).
- Empty member sets result in cleared assignments (no partitions assigned to anyone).

### Topic Creation Invariants
- Topic creation uses a blocking advisory lock (pg_advisory_lock), not a try-lock.
- All DDL is `IF NOT EXISTS`; all metadata inserts are `ON CONFLICT DO NOTHING`.
- If a topic already exists, subsequent `createTopic()` calls are no-ops regardless of configuration parameters (first call wins).

### Consumer Group Creation Invariants
- Consumer group creation requires the topic to already exist.
- Initial offsets for `latest` groups account for PostgreSQL sequence `is_called` state: `last_value` if sequence has been used, `last_value - 1` if unused.
- Consumer group creation is idempotent (`ON CONFLICT DO NOTHING` on both group and offset rows).

### BatchAccumulator Lifecycle
- `send()` is safe to call concurrently from multiple coroutines (channel is thread-safe).
- `close()` is a suspending function that completes only after all buffered records have been flushed (or failed via onError).
- After `close()` returns, `send()` throws `ClosedSendChannelException`.
- Callers who need bounded shutdown should wrap `close()` with `withTimeout()`.
