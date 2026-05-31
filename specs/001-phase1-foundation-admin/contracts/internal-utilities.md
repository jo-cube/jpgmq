# Internal Contract: Utilities (internal package)

**Package**: `io.jpgmq.internal`  
**Type**: Internal utilities (not exposed to library consumers)  
**Phase**: 1

---

## 1. Naming

```kotlin
package io.jpgmq.internal

/**
 * Generates database object names from topic name and partition number.
 * All generated names are deterministic and lowercase.
 */
object Naming {
    /** Validates topic name matches [a-z0-9_]+. Throws IllegalArgumentException. */
    fun validateTopicName(name: String)

    /** Parent partitioned table: "topic_{name}" */
    fun topicTable(topicName: String): String

    /** Partition table: "topic_{name}_p{n}" */
    fun partitionTable(topicName: String, n: Int): String

    /** Offset sequence: "topic_{name}_p{n}_offset_seq" */
    fun offsetSequence(topicName: String, n: Int): String

    /** BRIN index on offset: "topic_{name}_p{n}_offset_brin" */
    fun brinIndex(topicName: String, n: Int): String

    /** Key index (compacted): "topic_{name}_p{n}_key_idx" */
    fun keyIndex(topicName: String, n: Int): String
}
```

### Naming Rules

| Input | Output |
|-------|--------|
| `topicTable("orders")` | `"topic_orders"` |
| `partitionTable("orders", 0)` | `"topic_orders_p0"` |
| `offsetSequence("orders", 2)` | `"topic_orders_p2_offset_seq"` |
| `brinIndex("orders", 1)` | `"topic_orders_p1_offset_brin"` |
| `keyIndex("orders", 3)` | `"topic_orders_p3_key_idx"` |

### Validation Rules

| Input | Result |
|-------|--------|
| `"orders"` | Pass |
| `"order_events"` | Pass |
| `"abc123"` | Pass |
| `""` | Fail: IllegalArgumentException |
| `"Orders"` | Fail: uppercase |
| `"order-events"` | Fail: hyphen |
| `"order.events"` | Fail: dot |
| `"order events"` | Fail: space |

---

## 2. PartitionSelector

```kotlin
package io.jpgmq.internal

/**
 * Selects a partition for a message based on its key.
 *
 * - Non-null key: Guava Murmur3 (32-bit fixed) hash mod partitionCount
 * - Null key: ThreadLocalRandom (uniform distribution across partitions)
 *
 * Determinism guarantee: same key + same partitionCount = same partition (always).
 * Handles negative modulo: result is always in [0, partitionCount).
 */
class PartitionSelector(partitionCount: Int) {
    init { require(partitionCount > 0) }

    /** Returns partition number in [0, partitionCount). */
    fun select(key: ByteArray?): Int
}
```

### Behavioral Contract

| Input | Behavior |
|-------|----------|
| `key = null` | Random partition via `ThreadLocalRandom.nextInt(partitionCount)` |
| `key = byteArrayOf()` | Deterministic (empty array is a valid key) |
| `key = "abc".toByteArray()` | Same result every time for same partitionCount |
| `partitionCount = 0` | Throws `IllegalArgumentException` at construction |
| `partitionCount = 1` | Always returns 0 |
| Hash produces negative modulo | Corrected: `(hash % n + n) % n` pattern |

---

## 3. AdvisoryLocks

```kotlin
package io.jpgmq.internal

/** Lock class constants for two-argument advisory lock functions. */
object AdvisoryLockClass {
    const val TOPIC_DDL = 1
    const val PARTITION_CONSUMER = 2
    const val REBALANCE = 3
    const val RETENTION = 4
}

/** Key generation for advisory locks. */
object AdvisoryLocks {
    /** Key for topic DDL lock: hash of topic name. */
    fun topicDdlKey(topicName: String): Int

    /** Key for partition consumer lock: combined topic + partition hash. */
    fun partitionKey(topicName: String, partitionNum: Int): Int

    /** Key for rebalance lock: hash of group + topic. */
    fun rebalanceKey(groupId: String, topicName: String): Int

    /** Key for retention lock: global per topic partition. */
    fun retentionKey(topicName: String, partitionNum: Int): Int
}

/** Extension: Acquire blocking advisory lock (waits). */
fun java.sql.Connection.advisoryLock(cls: Int, key: Int)

/** Extension: Try non-blocking advisory lock (returns immediately). */
fun java.sql.Connection.tryAdvisoryLock(cls: Int, key: Int): Boolean

/** Extension: Release advisory lock. */
fun java.sql.Connection.releaseAdvisoryLock(cls: Int, key: Int)
```

### Key Space Design

| Class | Usage | Key Derivation |
|-------|-------|---------------|
| 1 (TOPIC_DDL) | Topic creation serialization | `topicName.hashCode()` |
| 2 (PARTITION_CONSUMER) | Partition ownership | `(topicName.hashCode() shl 16) or (partitionNum and 0xFFFF)` |
| 3 (REBALANCE) | Rebalance coordination | `(groupId + topicName).hashCode()` |
| 4 (RETENTION) | Retention job election | Same as partition key |

### Concurrency Semantics

| Function | Blocking | Use Case |
|----------|----------|----------|
| `advisoryLock(cls, key)` | Yes — waits | Topic DDL, Rebalance |
| `tryAdvisoryLock(cls, key)` | No — returns false if held | Partition ownership, Retention election |
| `releaseAdvisoryLock(cls, key)` | No | Explicit release (transaction-scoped operations) |

Note: Session-scoped advisory locks (on pinned connections) are released automatically when the connection closes. Explicit release is only needed for transaction-scoped patterns.
