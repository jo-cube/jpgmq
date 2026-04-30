# Public API Contract: TopicAdmin

**Package**: `io.jpgmq.admin`  
**Type**: Administrative operations  
**Phase**: 1

---

## Contract

```kotlin
package io.jpgmq.admin

/**
 * Administrative operations for topics and consumer groups.
 * Accessed via JpgmqClient.admin.
 *
 * Thread safety: All methods are thread-safe. Concurrent calls serialize
 * via database advisory locks (blocking).
 */
class TopicAdmin(/* internal: ConnectionManager */) {

    /**
     * Create a topic with the specified configuration. Idempotent.
     *
     * Behavior:
     *   - First call: creates all database objects and returns Created
     *   - Subsequent calls (same or different config): returns AlreadyExists
     *     with the original configuration (first call wins)
     *   - Concurrent calls: one acquires advisory lock and creates;
     *     others wait, then see IF NOT EXISTS / ON CONFLICT DO NOTHING
     *
     * @param config Topic configuration (name, partitions, compacted, retention)
     * @return TopicCreateResult.Created or TopicCreateResult.AlreadyExists
     * @throws IllegalArgumentException if topicName doesn't match [a-z0-9_]+
     * @throws IllegalArgumentException if partitionCount not in 1..256
     * @throws java.sql.SQLException on database errors
     */
    fun createTopic(config: TopicConfig): TopicCreateResult

    /**
     * Create a consumer group for an existing topic. Idempotent.
     *
     * Behavior:
     *   - First call: inserts group row, initializes offset rows, returns Created
     *   - Subsequent calls (same group_id): returns AlreadyExists with original config
     *   - EARLIEST: all offsets initialized to -1
     *   - LATEST: offsets initialized per sequence is_called semantics
     *
     * @param config Consumer group configuration
     * @return ConsumerGroupCreateResult.Created or ConsumerGroupCreateResult.AlreadyExists
     * @throws IllegalStateException if referenced topic does not exist
     * @throws java.sql.SQLException on database errors
     */
    fun createConsumerGroup(config: ConsumerGroupConfig): ConsumerGroupCreateResult
}
```

---

## Data Types

```kotlin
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

sealed class TopicCreateResult {
    data class Created(val config: TopicConfig) : TopicCreateResult()
    data class AlreadyExists(val existingConfig: TopicConfig) : TopicCreateResult()
}

sealed class ConsumerGroupCreateResult {
    data class Created(val config: ConsumerGroupConfig) : ConsumerGroupCreateResult()
    data class AlreadyExists(val existingConfig: ConsumerGroupConfig) : ConsumerGroupCreateResult()
}
```

---

## createTopic Preconditions

| Condition | Enforcement |
|-----------|-------------|
| `topicName` matches `[a-z0-9_]+` | `IllegalArgumentException` before DDL |
| `partitionCount` in 1..256 | `IllegalArgumentException` before DDL |
| Database is reachable | `SQLException` propagated |

## createTopic Postconditions (on Created)

| Object | Name Pattern | Type |
|--------|-------------|------|
| Parent table | `topic_{name}` | Partitioned by LIST |
| Partition tables | `topic_{name}_p{0..N-1}` | Partition of parent |
| Offset sequences | `topic_{name}_p{0..N-1}_offset_seq` | Sequence (start=1) |
| BRIN indexes | `topic_{name}_p{0..N-1}_offset_brin` | BRIN on offset |
| Key indexes | `topic_{name}_p{0..N-1}_key_idx` | B-tree on key (compacted only) |
| Metadata row | `pgmq_topics` | INSERT ON CONFLICT DO NOTHING |

## createConsumerGroup Preconditions

| Condition | Enforcement |
|-----------|-------------|
| Topic exists in `pgmq_topics` | `IllegalStateException` with clear message |
| Database is reachable | `SQLException` propagated |

## createConsumerGroup Postconditions (on Created)

| Object | Description |
|--------|-------------|
| Group row | `pgmq_consumer_groups` with config values |
| Offset rows | One `pgmq_offsets` row per partition with initial offset |

## Offset Initialization Rules

| Policy | Sequence State | committed_offset |
|--------|---------------|-----------------|
| EARLIEST | Any | -1 |
| LATEST | `is_called = false` (unused) | `last_value - 1` (typically 0) |
| LATEST | `is_called = true` (used) | `last_value` |

## Concurrency Behavior

| Scenario | Mechanism | Outcome |
|----------|-----------|---------|
| Concurrent createTopic (same name) | `pg_advisory_lock(1, hash)` | One creates, others wait then no-op |
| Concurrent createTopic (different names) | Different lock keys | Fully parallel |
| Concurrent createConsumerGroup | `ON CONFLICT DO NOTHING` | First creates, others no-op |
