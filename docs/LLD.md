# jpgmq — Low Level Design

**Version:** 1.0  
**Status:** Draft  
**Last Updated:** 2026-04-30

---

## 1. Project Structure

```
jpgmq/
├── build.gradle.kts
├── settings.gradle.kts
├── docker/
│   ├── docker-compose.yml          # integration test environment
│   ├── docker-compose.ci.yml       # CI override (no port exposure)
│   └── postgres/
│       └── Dockerfile              # postgres:17-alpine + init config
├── scripts/
│   ├── test-up.sh                  # start compose, wait for health
│   ├── test-down.sh
│   └── test-run.sh                 # up + gradle test + down
└── src/
    ├── main/
    │   └── kotlin/
    │       └── io/jpgmq/
    │           ├── JpgmqClient.kt          # entry point / builder
    │           ├── admin/
    │           │   └── TopicAdmin.kt
    │           ├── producer/
    │           │   ├── Producer.kt
    │           │   ├── ProducerRecord.kt
    │           │   └── BatchAccumulator.kt
    │           ├── consumer/
    │           │   ├── Consumer.kt
    │           │   ├── ConsumerRecord.kt
    │           │   ├── PartitionFetcher.kt
    │           │   └── OffsetStore.kt
    │           ├── rebalance/
    │           │   ├── RebalanceCoordinator.kt
    │           │   └── MembershipHeartbeat.kt
    │           ├── watermark/
    │           │   └── WatermarkTracker.kt
    │           ├── retention/
    │           │   └── RetentionJob.kt
    │           ├── connection/
    │           │   └── ConnectionManager.kt
    │           ├── otel/
    │           │   └── Instrumentation.kt
    │           └── internal/
    │               ├── AdvisoryLocks.kt
    │               ├── Naming.kt
    │               └── PartitionSelector.kt
    ├── main/
    │   └── resources/
    │       └── db/migration/
    │           └── V1__create_metadata_tables.sql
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

    fun partitionKey(topicName: String, partitionNum: Int): Int =
        (topicName.hashCode() shl 16) or (partitionNum and 0xFFFF)

    fun rebalanceKey(groupId: String, topicName: String): Int =
        (groupId + topicName).hashCode()

    fun retentionKey(topicName: String, partitionNum: Int): Int =
        partitionKey(topicName, partitionNum)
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
    fun topicTable(topicName: String) = "topic_$topicName"
    fun partitionTable(topicName: String, n: Int) = "topic_${topicName}_p$n"
    fun offsetSequence(topicName: String, n: Int) = "topic_${topicName}_p${n}_offset_seq"
    fun brinIndex(topicName: String, n: Int) = "topic_${topicName}_p${n}_offset_brin"
    fun keyIndex(topicName: String, n: Int) = "topic_${topicName}_p${n}_key_idx"

    fun validateTopicName(name: String) {
        require(name.matches(Regex("[a-z0-9_]+"))) {
            "Topic name must match [a-z0-9_]+, got: $name"
        }
    }
}
```

### PartitionSelector.kt

```kotlin
package io.jpgmq.internal

import com.google.common.hash.Hashing

class PartitionSelector(private val partitionCount: Int) {
    fun select(key: ByteArray?): Int {
        if (key == null) return (Math.random() * partitionCount).toInt()
        val hash = Hashing.murmur3_32_fixed().hashBytes(key).asInt()
        val mod = hash % partitionCount
        return if (mod < 0) mod + partitionCount else mod
    }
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

    fun createTopic(config: TopicConfig) {
        // Acquire DDL advisory lock to prevent concurrent creation races
        connectionManager.withPooledConnection { conn ->
            val locked = conn.tryAdvisoryLock(
                AdvisoryLockClass.TOPIC_DDL,
                AdvisoryLocks.topicDdlKey(config.topicName)
            )
            check(locked) { "Could not acquire DDL lock for topic ${config.topicName}" }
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

    fun createConsumerGroup(config: ConsumerGroupConfig) {
        // Inserts group row and initialises pgmq_offsets rows for all partitions
        // Uses INSERT ... ON CONFLICT DO NOTHING (idempotent)
    }

    private fun applyTopicDdl(conn: java.sql.Connection, config: TopicConfig) {
        // CREATE TABLE IF NOT EXISTS topic_{name} (...)  PARTITION BY LIST (partition_num)
        // for n in 0 until partitionCount:
        //   CREATE TABLE IF NOT EXISTS topic_{name}_pN PARTITION OF ...
        //   CREATE SEQUENCE IF NOT EXISTS topic_{name}_pN_offset_seq OWNED BY ...
        //   CREATE INDEX IF NOT EXISTS ... USING BRIN (offset)
        //   if compacted: CREATE INDEX IF NOT EXISTS ... (key)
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
)
```

### Producer.kt

```kotlin
package io.jpgmq.producer

interface Producer : AutoCloseable {
    /**
     * Produce a single record synchronously. Blocks until committed.
     * Returns the (partitionNum, offset) of the written record.
     */
    suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress

    /**
     * Produce a batch atomically in a single transaction.
     * All records in the batch go to their respective partitions
     * but are committed together.
     */
    suspend fun produceBatch(topicName: String, records: List<ProducerRecord>): List<RecordAddress>
}

data class RecordAddress(val partitionNum: Int, val offset: Long)
```

### ProducerImpl.kt (core write path — raw JDBC)

```kotlin
// Core single-record write using raw JDBC for minimal overhead
private fun writeRecord(
    conn: java.sql.Connection,
    topicName: String,
    record: ProducerRecord,
    topicConfig: TopicConfig
): RecordAddress {
    val partitionNum = partitionSelector.select(record.key)

    // Step 1: next offset (non-transactional — intentional)
    val offset = nextOffset(conn, topicName, partitionNum)

    // Step 2: inject OTel trace context into headers
    val headersWithCtx = instrumentation.injectTraceContext(record.headers)

    conn.autoCommit = false
    try {
        // Step 3: register inflight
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

        // Step 4: insert record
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

        // Step 5: inline compaction delete (compacted topics only)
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

        // Step 6: clear inflight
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
        throw e
    }
}

private fun nextOffset(conn: java.sql.Connection, topicName: String, partitionNum: Int): Long {
    conn.prepareStatement(
        "SELECT nextval(?)"
    ).use { stmt ->
        stmt.setString(1, Naming.offsetSequence(topicName, partitionNum))
        stmt.executeQuery().use { rs ->
            rs.next()
            return rs.getLong(1)
        }
    }
}
```

### BatchAccumulator.kt

```kotlin
package io.jpgmq.producer

import kotlinx.coroutines.*
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.flow.*
import kotlin.time.Duration

/**
 * Accumulates ProducerRecords and flushes either when:
 *  - maxBatchSize records are buffered, or
 *  - lingerDuration has elapsed since the first record in the current batch
 *
 * Flushed batches are written as a single transaction via produceBatch().
 */
class BatchAccumulator(
    private val producer: Producer,
    private val topicName: String,
    private val maxBatchSize: Int = 500,
    private val lingerDuration: Duration = Duration.milliseconds(5),
    private val scope: CoroutineScope
) {
    private val channel = Channel<ProducerRecord>(capacity = Channel.UNLIMITED)

    init {
        scope.launch { drainLoop() }
    }

    suspend fun send(record: ProducerRecord) = channel.send(record)

    private suspend fun drainLoop() {
        while (isActive) {
            val batch = mutableListOf<ProducerRecord>()
            // Block until first record arrives
            batch.add(channel.receive())
            // Drain up to maxBatchSize within lingerDuration window
            val deadline = System.currentTimeMillis() + lingerDuration.inWholeMilliseconds
            while (batch.size < maxBatchSize) {
                val remaining = deadline - System.currentTimeMillis()
                if (remaining <= 0) break
                val next = withTimeoutOrNull(remaining) { channel.receive() } ?: break
                batch.add(next)
            }
            runCatching { producer.produceBatch(topicName, batch) }
                .onFailure { /* log + surface via callback if configured */ }
        }
    }

    fun close() = channel.close()
}
```

---

## 6. WatermarkTracker

```kotlin
package io.jpgmq.watermark

class WatermarkTracker(private val connectionManager: ConnectionManager) {

    /**
     * Returns the highest offset safe to read for the given partition.
     * = MIN(inflight offset) - 1, or current sequence last_value if no inflights.
     */
    fun safeWatermark(conn: java.sql.Connection, topicName: String, partitionNum: Int): Long {
        conn.prepareStatement("""
            SELECT COALESCE(
                MIN(i.offset) - 1,
                s.last_value
            )
            FROM pgmq_inflight_offsets i
            RIGHT JOIN (
                SELECT last_value FROM ${Naming.offsetSequence(topicName, partitionNum)}
            ) s ON true
            WHERE i.topic_name = ? AND i.partition_num = ?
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

### ConsumerRecord.kt

```kotlin
package io.jpgmq.consumer

data class ConsumerRecord(
    val topicName: String,
    val partitionNum: Int,
    val offset: Long,
    val key: ByteArray?,
    val value: ByteArray?,      // null = tombstone
    val headers: Map<String, String>,
    val producedAt: java.time.Instant
)
```

### Consumer.kt

```kotlin
package io.jpgmq.consumer

interface Consumer : AutoCloseable {
    /**
     * Poll for records across all assigned partitions.
     * Returns when at least one record is available or pollTimeoutMs elapses.
     * Pauses automatically during rebalance.
     */
    suspend fun poll(maxRecordsPerPartition: Int = 500): List<ConsumerRecord>

    /**
     * Commit the given offset as the last processed offset for its partition.
     * Callers pass the offset of the last record in the processed batch.
     */
    suspend fun commit(partitionNum: Int, offset: Long)

    /**
     * Commit offsets for multiple partitions atomically.
     */
    suspend fun commitAll(offsets: Map<Int, Long>)

    /**
     * Returns current lag (watermark - committed_offset) per assigned partition.
     */
    suspend fun lag(): Map<Int, Long>
}
```

### PartitionFetcher.kt (raw JDBC hot path)

```kotlin
package io.jpgmq.consumer

class PartitionFetcher(
    private val pinnedConn: java.sql.Connection,
    private val topicName: String,
    private val partitionNum: Int,
    private val watermarkTracker: WatermarkTracker,
    private val offsetStore: OffsetStore,
    private val instrumentation: Instrumentation,
    private val groupId: String
) {
    fun fetch(maxRecords: Int): List<ConsumerRecord> {
        val committedOffset = offsetStore.getCommitted(groupId, topicName, partitionNum)
        val watermark = watermarkTracker.safeWatermark(pinnedConn, topicName, partitionNum)

        if (watermark <= committedOffset) return emptyList()

        val records = mutableListOf<ConsumerRecord>()

        pinnedConn.prepareStatement("""
            SELECT partition_num, offset, key, value, headers, produced_at
            FROM ${Naming.partitionTable(topicName, partitionNum)}
            WHERE partition_num = ?
              AND offset > ?
              AND offset <= ?
            ORDER BY offset
            LIMIT ?
        """).use { stmt ->
            stmt.setInt(1, partitionNum)
            stmt.setLong(2, committedOffset)
            stmt.setLong(3, watermark)
            stmt.setInt(4, maxRecords)
            stmt.executeQuery().use { rs ->
                while (rs.next()) {
                    val headers = rs.getString("headers")
                        ?.let { parseHeaders(it) } ?: emptyMap()

                    // Restore OTel trace context for consumer span creation
                    val spanContext = instrumentation.extractTraceContext(headers)

                    records.add(ConsumerRecord(
                        topicName   = topicName,
                        partitionNum = rs.getInt("partition_num"),
                        offset      = rs.getLong("offset"),
                        key         = rs.getBytes("key"),
                        value       = rs.getBytes("value"),
                        headers     = headers.filterKeys { !it.startsWith("_otel_") },
                        producedAt  = rs.getTimestamp("produced_at").toInstant()
                    ))
                }
            }
        }

        instrumentation.recordConsumerLag(
            groupId, topicName, partitionNum, watermark - (records.lastOrNull()?.offset ?: committedOffset)
        )

        return records
    }
}
```

### OffsetStore.kt

```kotlin
package io.jpgmq.consumer

class OffsetStore(private val connectionManager: ConnectionManager) {

    fun getCommitted(groupId: String, topicName: String, partitionNum: Int): Long {
        // SELECT committed_offset FROM pgmq_offsets WHERE ...
        // Returns -1 if no row exists (new group + earliest) or max sequence value (latest)
    }

    fun commit(groupId: String, topicName: String, partitionNum: Int, offset: Long) {
        // UPDATE pgmq_offsets SET committed_offset = ?, updated_at = now()
        // WHERE group_id = ? AND topic_name = ? AND partition_num = ?
    }

    fun commitAll(groupId: String, topicName: String, offsets: Map<Int, Long>) {
        // Batch UPDATE in a single transaction via JDBI batch or raw JDBC batch
    }
}
```

---

## 8. RebalanceCoordinator

```kotlin
package io.jpgmq.rebalance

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

    suspend fun join(config: ConsumerGroupConfig) {
        insertMembership()
        delay(config.rebalanceDelayMs.toLong())
        runRebalance()
    }

    private suspend fun runRebalance() {
        // Acquire rebalance coordinator lock — spin with backoff
        val lockKey = AdvisoryLocks.rebalanceKey(groupId, topicName)
        connectionManager.withPinnedConnection { conn ->
            while (!conn.tryAdvisoryLock(AdvisoryLockClass.REBALANCE, lockKey)) {
                delay(50)
            }
            try {
                val members = fetchActiveMembers(conn)
                val currentAssignments = fetchCurrentAssignments(conn)
                val newAssignments = stickyRoundRobin(members, currentAssignments, partitionCount)
                writeAssignments(conn, newAssignments)
                setAllMembersStable(conn, members)
                currentEpoch++
            } finally {
                conn.releaseAdvisoryLock(AdvisoryLockClass.REBALANCE, lockKey)
            }
        }
        applyMyAssignment()
    }

    /**
     * Sticky round-robin: keep existing (member -> partition) pairs
     * where the member is still active. Distribute freed partitions
     * to members with below-average assignment counts.
     */
    private fun stickyRoundRobin(
        members: List<String>,
        current: Map<Int, String>,       // partitionNum -> memberId
        partitionCount: Int
    ): Map<Int, String> {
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

    private fun applyMyAssignment() {
        // Read pgmq_partition_assignments for my memberId
        // Acquire partition advisory locks for each assigned partition
        // Update assignedPartitions and status = STABLE
    }

    suspend fun leave() {
        updateStatus(MemberStatus.LEAVING)
        releasePartitionLocks()
        deleteMembership()
        runRebalance()  // immediate, no delay
    }
}
```

### MembershipHeartbeat.kt

```kotlin
package io.jpgmq.rebalance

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
            checkForStaleMembers()
        }
    }

    private fun updateHeartbeat() {
        // UPDATE pgmq_group_members SET heartbeat_at = now()
        // WHERE group_id = ? AND member_id = ?
    }

    private suspend fun checkForStaleMembers() {
        // SELECT count(*) FROM pgmq_group_members
        // WHERE group_id = ? AND heartbeat_at < now() - (session_timeout_ms || ' ms')::interval
        // If count > 0: trigger rebalance
        val staleCount = queryStaleMembers()
        if (staleCount > 0) {
            // DELETE stale rows first
            deleteStaleMembers()
            coordinator.runRebalance()
        }
    }
}
```

---

## 9. RetentionJob

```kotlin
package io.jpgmq.retention

class RetentionJob(
    private val topicName: String,
    private val partitionNum: Int,
    private val topicConfig: TopicConfig,
    private val connectionManager: ConnectionManager,
    private val intervalMs: Long = 60_000,
    private val scope: CoroutineScope
) {
    fun start(): Job = scope.launch {
        val lockKey = AdvisoryLocks.retentionKey(topicName, partitionNum)
        connectionManager.withPinnedConnection { conn ->
            val acquired = conn.tryAdvisoryLock(AdvisoryLockClass.RETENTION, lockKey)
            if (!acquired) return@withPinnedConnection  // another instance holds it

            try {
                while (isActive) {
                    delay(intervalMs)
                    runRetention(conn)
                    cleanupInflight(conn)
                }
            } finally {
                conn.releaseAdvisoryLock(AdvisoryLockClass.RETENTION, lockKey)
            }
        }
    }

    private fun runRetention(conn: java.sql.Connection) {
        val retentionMs = topicConfig.retentionMs ?: return
        val sql = if (topicConfig.compacted) {
            // Tombstones only
            """DELETE FROM ${Naming.partitionTable(topicName, partitionNum)}
               WHERE value IS NULL
                 AND produced_at < now() - ($retentionMs || ' milliseconds')::interval"""
        } else {
            """DELETE FROM ${Naming.partitionTable(topicName, partitionNum)}
               WHERE produced_at < now() - ($retentionMs || ' milliseconds')::interval"""
        }
        conn.createStatement().use { it.executeUpdate(sql) }
    }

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

class Instrumentation(private val otel: OpenTelemetry) {
    private val tracer: Tracer = otel.getTracer("io.jpgmq", "1.0.0")
    private val meter: Meter  = otel.getMeter("io.jpgmq")
    private val propagator: TextMapPropagator = otel.propagators.textMapPropagator

    // Metrics
    val producerLatency  = meter.histogramBuilder("jpgmq.producer.latency_ms").build()
    val batchSize        = meter.histogramBuilder("jpgmq.producer.batch_size").ofLongs().build()
    val consumerLag      = meter.gaugeBuilder("jpgmq.consumer.lag").ofLongs().build()
    val pollLatency      = meter.histogramBuilder("jpgmq.consumer.poll_latency_ms").build()
    val rebalanceCounter = meter.counterBuilder("jpgmq.rebalance.count").build()

    // Trace context: W3C Trace Context into/out of headers map
    fun injectTraceContext(headers: Map<String, String>): Map<String, String> {
        val mutable = headers.toMutableMap()
        propagator.inject(io.opentelemetry.context.Context.current(), mutable) { map, k, v ->
            // Map _otel_ prefix to avoid collision with caller headers
            map["_otel_$k"] = v
        }
        return mutable
    }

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

class JpgmqClient private constructor(
    internal val connectionManager: ConnectionManager,
    internal val topicAdmin: TopicAdmin,
    internal val instrumentation: Instrumentation,
    internal val scope: CoroutineScope
) : AutoCloseable {

    fun createTopic(config: TopicConfig) = topicAdmin.createTopic(config)

    fun createConsumerGroup(config: ConsumerGroupConfig) =
        topicAdmin.createConsumerGroup(config)

    fun producer(): Producer = ProducerImpl(connectionManager, instrumentation, scope)

    fun consumer(groupId: String, topicName: String): Consumer =
        ConsumerImpl(groupId, topicName, connectionManager, instrumentation, scope)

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

        fun build(): JpgmqClient {
            val ds = requireNotNull(dataSource) { "DataSource must be provided" }
            val scope = coroutineScope
                ?: CoroutineScope(SupervisorJob() + Dispatchers.IO)
            val connMgr = ConnectionManager(ds)
            connMgr.applyMigrations()   // Flyway — idempotent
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
      POSTGRES_PASSWORD: jpgmq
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
            username = "jpgmq"
            password = "jpgmq"
            maximumPoolSize = 20
        })
    }
}
```

### Test Categories

**Unit tests** (no Docker required — use mocks or in-process logic):
- `BatchAccumulatorTest` — verifies linger/count flushing behaviour using a mock producer.
- `PartitionSelectorTest` — verifies Murmur3 distribution and negative modulo handling.
- `StickyRoundRobinTest` — verifies rebalance assignment logic in isolation.
- `NamingTest` — verifies table/sequence name generation and validation.

**Integration tests** (require Docker Compose Postgres):
- `TopicAdminIntegrationTest` — create topic, idempotency, concurrent creation race.
- `ProducerIntegrationTest` — single write, batch write, compaction delete, tombstone, watermark registration.
- `WatermarkTrackerIntegrationTest` — watermark with no inflights, with inflights, with abandoned inflights.
- `ConsumerIntegrationTest` — poll from earliest/latest, commit, resume after restart, lag API.
- `RebalanceCoordinatorIntegrationTest` — join, sticky assignment, graceful leave, crash recovery (kill connection).
- `RetentionJobIntegrationTest` — standard retention, tombstone retention, inflight GC.

**End-to-end tests** (multi-instance, require Docker Compose):
- `ProducerConsumerE2ETest` — produce N records, consume and commit, verify all received in order.
- `CompactionE2ETest` — produce multiple versions of same key, verify consumer sees correct final state.
- `RebalanceE2ETest` — start 3 consumers, verify even partition distribution; kill one, verify rebalance.
- `DistributedTracingE2ETest` — produce with active OTel span, consume, verify extracted context matches.

### Test Conventions

- Each integration test creates a fresh topic with a unique name (UUID suffix) to avoid state bleed between tests.
- `@BeforeEach` calls `JpgmqClient.Builder().dataSource(TestDataSource.instance).build()`.
- `@AfterEach` drops the test topic tables and deletes metadata rows, or relies on unique topic names.
- E2E tests that simulate crashes use `conn.close()` on the pinned connection directly.
- All integration tests are tagged `@Tag("integration")` and excluded from the default Gradle test task. A separate `integrationTest` task runs them: `./gradlew integrationTest` (requires compose to be up).

---

## 13. build.gradle.kts (dependency summary)

```kotlin
dependencies {
    implementation("org.jetbrains.kotlinx:kotlinx-coroutines-core:1.8.0")
    implementation("org.jdbi:jdbi3-core:3.45.0")
    implementation("org.jdbi:jdbi3-kotlin:3.45.0")
    implementation("com.zaxxer:HikariCP:5.1.0")
    implementation("org.flywaydb:flyway-core:10.12.0")
    implementation("org.flywaydb:flyway-database-postgresql:10.12.0")
    implementation("org.postgresql:postgresql:42.7.3")
    implementation("com.google.guava:guava:33.2.0-jre")   // Murmur3
    implementation("io.opentelemetry:opentelemetry-api:1.38.0")
    implementation("io.opentelemetry:opentelemetry-sdk:1.38.0")
    implementation("org.slf4j:slf4j-api:2.0.13")

    testImplementation("org.junit.jupiter:junit-jupiter:5.10.2")
    testImplementation("io.mockk:mockk:1.13.11")
    testRuntimeOnly("ch.qos.logback:logback-classic:1.5.6")
}
```
