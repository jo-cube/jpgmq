# Quickstart: Consumer Polling & Rebalance

**Feature**: 003-consumer-rebalance

## Prerequisites

- Phase 1 (foundation & admin) and Phase 2 (producer & watermark) fully implemented and tests passing
- Docker Compose running: `./scripts/test-up.sh`
- Gradle builds cleanly: `./gradlew build`

## Usage Examples

### Basic Poll-Process-Commit Loop

```kotlin
val client = JpgmqClient.Builder()
    .dataSource(pgDataSource)
    .build()

// Topic and consumer group must exist (Phase 1 admin)
client.admin.createTopic(TopicConfig(topicName = "orders", partitionCount = 4))
client.admin.createConsumerGroup(ConsumerGroupConfig(
    groupId = "order-processor",
    topicName = "orders",
    initialOffset = InitialOffset.LATEST
))

// Create a consumer — joins group, triggers rebalance, acquires partitions
val consumer = client.consumer(ConsumerConfig(
    groupId = "order-processor",
    topicName = "orders"
))

// Poll-process-commit loop
while (true) {
    val records = consumer.poll()  // suspends up to pollTimeoutMs (default 1s)
    if (records.isEmpty()) continue

    for (record in records) {
        val payload = record.value?.decodeToString() ?: "(tombstone)"
        println("partition=${record.partitionNum} offset=${record.offset} key=${record.key?.decodeToString()} value=$payload")
        // ... process record ...
    }

    // Commit highest offset per partition
    val offsets = records.groupBy { it.partitionNum }
        .mapValues { (_, recs) -> recs.maxOf { it.offset } }
    consumer.commitAll(offsets)
}
```

### Single-Partition Commit

```kotlin
val records = consumer.poll()
for (record in records) {
    processRecord(record)
    // Commit after each record for at-most-once-per-crash semantics
    consumer.commit(record.partitionNum, record.offset)
}
```

### Checking Consumer Lag

```kotlin
val lagPerPartition = consumer.lag()
for ((partition, lag) in lagPerPartition) {
    println("Partition $partition: $lag records behind")
}
// Output:
// Partition 0: 42 records behind
// Partition 1: 0 records behind
// Partition 2: 7 records behind
```

### Inspecting Assigned Partitions

```kotlin
println("Assigned: ${consumer.assignedPartitions()}")
// Output: Assigned: [0, 1, 2]  (depends on rebalance result)
```

### Multi-Consumer (Parallel Processing)

```kotlin
// Launch 3 consumers in the same group — partitions distribute automatically
val consumers = (1..3).map { i ->
    scope.async {
        val c = client.consumer(ConsumerConfig(
            groupId = "order-processor",
            topicName = "orders",
            heartbeatIntervalMs = 2_000,
            sessionTimeoutMs = 8_000
        ))
        println("Consumer $i assigned: ${c.assignedPartitions()}")
        // Each gets a subset of the 4 partitions
        c
    }
}
// Consumer 1 assigned: [0, 1]
// Consumer 2 assigned: [2]
// Consumer 3 assigned: [3]
```

### Graceful Shutdown

```kotlin
// close() leaves the group, triggers immediate rebalance,
// and releases all partition advisory locks.
// May block briefly if another rebalance is in progress.
consumer.close()
```

### Custom CoroutineScope

```kotlin
// Provide your own scope to control heartbeat lifecycle
val appScope = CoroutineScope(SupervisorJob() + Dispatchers.IO)

val client = JpgmqClient.Builder()
    .dataSource(pgDataSource)
    .coroutineScope(appScope)
    .build()

// Cancelling appScope stops all heartbeats across all consumers created by this client
// appScope.cancel()
```

### Produce then Consume (End-to-End)

```kotlin
val producer = client.producer()
val consumer = client.consumer(ConsumerConfig(
    groupId = "e2e-group",
    topicName = "events"
))

// Produce 10 records
repeat(10) { i ->
    producer.produce("events", ProducerRecord(
        key = "key-$i".toByteArray(),
        value = "value-$i".toByteArray()
    ))
}

// Consume them all
val allRecords = mutableListOf<ConsumerRecord>()
while (allRecords.size < 10) {
    allRecords += consumer.poll()
}
println("Consumed ${allRecords.size} records")
consumer.commitAll(
    allRecords.groupBy { it.partitionNum }
        .mapValues { (_, recs) -> recs.maxOf { it.offset } }
)
```

## Key Invariants to Remember

1. **Groups and topics must exist before consuming** — `consumer()` throws `IllegalStateException` if the group doesn't exist or the topic mismatches
2. **Committed offsets only move forward** — committing offset <= current is a silent no-op
3. **poll() returns empty during rebalance** — status is JOINING until assignments are applied
4. **Pinned connections hold advisory locks** — one pinned connection per assigned partition, never returned to pool
5. **Heartbeat keeps you alive** — if heartbeat lapses past `sessionTimeoutMs`, other members evict you and rebalance
6. **close() may block briefly** — it acquires the rebalance advisory lock for the final reassignment
7. **At-least-once by default** — records may be redelivered if crash occurs between process and commit
8. **Watermark bounds reads** — consumer never sees records with uncommitted inflight markers from active producers
9. **Single topic per consumer** — v1 does not support multi-topic subscription
10. **No auto-reconnect** — if the pooled connection source fails entirely, create a new consumer
11. **Commit requires current ownership** — if a rebalance revokes a partition between poll and commit, that commit is rejected and the record may be redelivered

## Running Tests

```bash
# Start test infrastructure
./scripts/test-up.sh

# Run unit tests (no Docker needed)
./gradlew test

# Run integration tests (requires Docker Compose)
./gradlew integrationTest

# Stop test infrastructure
./scripts/test-down.sh
```

## Files to Implement (Phase 3)

| File | Type | Description |
|------|------|-------------|
| `src/main/kotlin/io/jpgmq/consumer/Consumer.kt` | Interface | poll, commit, commitAll, lag, assignedPartitions |
| `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt` | Class | Orchestrates fetchers + rebalance + heartbeat |
| `src/main/kotlin/io/jpgmq/consumer/ConsumerConfig.kt` | Data class | Consumer configuration with validation |
| `src/main/kotlin/io/jpgmq/consumer/ConsumerRecord.kt` | Data class | Consumed record (OTel stripped) |
| `src/main/kotlin/io/jpgmq/consumer/PartitionFetcher.kt` | Class | Raw JDBC fetch on pinned connection |
| `src/main/kotlin/io/jpgmq/consumer/OffsetStore.kt` | Class | Monotonic offset read/write |
| `src/main/kotlin/io/jpgmq/rebalance/MemberStatus.kt` | Enum | JOINING, STABLE, LEAVING |
| `src/main/kotlin/io/jpgmq/rebalance/RebalanceCoordinator.kt` | Class | Join, leave, sticky RR, epoch |
| `src/main/kotlin/io/jpgmq/rebalance/MembershipHeartbeat.kt` | Class | Background heartbeat loop |
| `src/main/kotlin/io/jpgmq/rebalance/StickyRoundRobin.kt` | Object | Pure assignment algorithm |
| `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt` | Update | Add consumer lag, poll latency, rebalance counter |
| `src/main/kotlin/io/jpgmq/JpgmqClient.kt` | Update | Add consumer() factory, CoroutineScope, scope cancel |
| `src/test/kotlin/io/jpgmq/consumer/OffsetStoreTest.kt` | Unit test | Monotonicity, missing row error |
| `src/test/kotlin/io/jpgmq/rebalance/StickyRoundRobinTest.kt` | Unit test | Assignment algorithm correctness |
| `src/integrationTest/kotlin/io/jpgmq/consumer/ConsumerIntegrationTest.kt` | Integration | Poll, commit, resume, lag, timeout |
| `src/integrationTest/kotlin/io/jpgmq/rebalance/RebalanceCoordinatorIntegrationTest.kt` | Integration | Join, rebalance, leave, crash, epoch |
| `src/integrationTest/kotlin/io/jpgmq/e2e/ProducerConsumerE2ETest.kt` | E2E | Produce N → consume all → verify order |
| `src/integrationTest/kotlin/io/jpgmq/e2e/RebalanceE2ETest.kt` | E2E | Multi-consumer, crash recovery, epoch convergence |

## Implementation Order

```
Phase 3a: Data models + pure logic (unit-testable, no DB)
  1. ConsumerConfig.kt
  2. ConsumerRecord.kt
  3. MemberStatus.kt
  4. StickyRoundRobin.kt
  5. Consumer.kt (interface only)

Phase 3b: Stateful components (DB interaction)
  6. OffsetStore.kt
  7. PartitionFetcher.kt
  8. RebalanceCoordinator.kt
  9. MembershipHeartbeat.kt

Phase 3c: Orchestration + wiring
  10. ConsumerImpl.kt
  11. JpgmqClient.kt updates
  12. Instrumentation.kt updates

Phase 3d: Tests
  13. StickyRoundRobinTest.kt (unit)
  14. OffsetStoreTest.kt (unit)
  15. ConsumerIntegrationTest.kt
  16. RebalanceCoordinatorIntegrationTest.kt
  17. ProducerConsumerE2ETest.kt
  18. RebalanceE2ETest.kt
```
