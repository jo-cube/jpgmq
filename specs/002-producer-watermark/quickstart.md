# Quickstart: Producer Write Path & Safe-Read Watermark

**Feature**: 002-producer-watermark

## Prerequisites

- Phase 1 (foundation & admin) fully implemented and tests passing
- Docker Compose running: `./scripts/test-up.sh`
- Gradle builds cleanly: `./gradlew build`

## Usage Examples

### Single Record Production

```kotlin
val client = JpgmqClient.Builder()
    .dataSource(pgDataSource)
    .build()

// Topic must exist first (Phase 1 admin)
client.admin.createTopic(TopicConfig(topicName = "orders", partitionCount = 4))

// Create a producer
val producer = client.producer()

// Produce a single record
val address = producer.produce("orders", ProducerRecord(
    key = "order-123".toByteArray(),
    value = """{"amount": 99.99}""".toByteArray(),
    headers = mapOf("source" to "checkout-service")
))

println("Stored at partition=${address.partitionNum}, offset=${address.offset}")
// Output: Stored at partition=2, offset=1
```

### Batch Production (Atomic)

```kotlin
val records = (1..100).map { i ->
    ProducerRecord(
        key = "item-$i".toByteArray(),
        value = """{"seq": $i}""".toByteArray()
    )
}

// All 100 records commit atomically or fail together
val addresses = producer.produceBatch("orders", records)
println("Produced ${addresses.size} records across partitions")
```

### Tombstone (Null Value)

```kotlin
// On a compacted topic, this deletes all prior records with key "user-456"
producer.produce("users", ProducerRecord(
    key = "user-456".toByteArray(),
    value = null  // tombstone
))
```

### BatchAccumulator (Async Buffered Production)

```kotlin
val scope = CoroutineScope(Dispatchers.IO + SupervisorJob())

val accumulator = BatchAccumulator(
    producer = producer,
    topicName = "events",
    maxBatchSize = 50,
    lingerDuration = 10.milliseconds,
    scope = scope,
    onError = { e, batch -> logger.error("Failed to flush ${batch.size} records", e) }
)

// Send records — they're buffered and flushed in batches
repeat(200) { i ->
    accumulator.send(ProducerRecord(
        key = "event-$i".toByteArray(),
        value = """{"type": "click"}""".toByteArray()
    ))
}

// Graceful shutdown: flushes remaining buffered records
accumulator.close()  // suspending — waits for drain
```

### Watermark Query (Testing/Debugging)

```kotlin
val watermarkTracker = WatermarkTracker(connectionManager)

// Get the safe-read boundary for partition 0
connectionManager.withPooledConnection { conn ->
    val watermark = watermarkTracker.safeWatermark(conn, "orders", partitionNum = 0)
    println("Safe to read up to offset $watermark on partition 0")
}
```

## Key Invariants to Remember

1. **Topics must exist before producing** — `produce()` to non-existent topic throws `IllegalStateException`
2. **Offsets may have gaps** — rolled-back transactions consume sequence values permanently
3. **Inflight markers are auto-committed** — visible to other sessions immediately, even before the main transaction commits
4. **Compaction is inline** — on compacted topics, old records with the same key are deleted within the produce transaction
5. **`_otel_` header prefix is reserved** — constructing `ProducerRecord` with such keys throws `IllegalArgumentException`
6. **BatchAccumulator uses caller's scope** — cancelling the scope stops the drain loop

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

## Files to Implement (Phase 2)

| File | Type | Description |
|------|------|-------------|
| `src/main/kotlin/io/jpgmq/producer/Producer.kt` | Interface | produce() + produceBatch() |
| `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt` | Class | Raw JDBC write path |
| `src/main/kotlin/io/jpgmq/producer/ProducerRecord.kt` | Data class | Input record + validation |
| `src/main/kotlin/io/jpgmq/producer/RecordAddress.kt` | Data class | (partition, offset) result |
| `src/main/kotlin/io/jpgmq/producer/BatchAccumulator.kt` | Class | Coroutine buffer + flush |
| `src/main/kotlin/io/jpgmq/watermark/WatermarkTracker.kt` | Class | Safe watermark computation |
| `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt` | Class | OTel metrics + trace context |
| `src/main/kotlin/io/jpgmq/internal/HeaderCodec.kt` | Object | JSON header serialization |
| `src/main/kotlin/io/jpgmq/JpgmqClient.kt` | Update | Add producer() factory, OTel, scope |
| `src/test/.../BatchAccumulatorTest.kt` | Unit test | Flush triggers, close semantics |
| `src/test/.../HeaderCodecTest.kt` | Unit test | JSON round-trip |
| `src/integrationTest/.../ProducerIntegrationTest.kt` | Integration | Write path + inflight visibility |
| `src/integrationTest/.../WatermarkTrackerIntegrationTest.kt` | Integration | Watermark computation |
