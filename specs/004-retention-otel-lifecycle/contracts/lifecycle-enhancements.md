# Contract: Lifecycle Enhancements (Phase 4)

**Scope**: Modifications to `JpgmqClient`, `ConsumerImpl`, `ProducerImpl`, `PartitionFetcher`

## JpgmqClient.Builder — retentionIntervalMs

```kotlin
class Builder {
    // Existing
    private var dataSource: javax.sql.DataSource? = null
    private var openTelemetry: OpenTelemetry = GlobalOpenTelemetry.get()
    private var coroutineScope: CoroutineScope? = null
    
    // NEW
    private var retentionIntervalMs: Long = 60_000L

    fun retentionIntervalMs(ms: Long) = apply { retentionIntervalMs = ms }
    
    fun build(): JpgmqClient {
        // ... existing logic ...
        // retentionIntervalMs is stored on JpgmqClient and passed to ConsumerImpl
    }
}
```

### Behavioral Contract
- Default: 60,000 ms (60 seconds).
- The value is passed through to `RetentionJob` when consumers start retention for assigned partitions.
- The inflight GC threshold (30 seconds) is NOT configurable — it is hardcoded in `RetentionJob`.

## ConsumerImpl — Retention Integration

### Modified Lifecycle

```kotlin
internal class ConsumerImpl {
    // NEW: Map of partition → retention Job
    private val retentionJobs = mutableMapOf<Int, Job>()
    
    // Modified: On partition assignment (during rebalance), start retention
    // Modified: On partition revocation (during rebalance), stop retention
    // Modified: close() stops all retention jobs before coordinator.leave()
}
```

### close() Ordering

```kotlin
override fun close() {
    // 1. Cancel heartbeat
    heartbeatJob?.cancel()
    
    // 2. Cancel all retention jobs (before closing connections)
    retentionJobs.values.forEach { it.cancel() }
    retentionJobs.clear()
    
    // 3. Leave group (deletes membership, releases partition locks, closes connections)
    runBlocking { coordinator.leave() }
}
```

### Retention Start/Stop Hooks

These are called by `RebalanceCoordinator` during partition assignment/revocation:

```kotlin
// Called when partitions are assigned to this consumer
internal fun onPartitionsAssigned(partitions: Set<Int>) {
    for (partitionNum in partitions) {
        val job = RetentionJob(
            topicName = config.topicName,
            partitionNum = partitionNum,
            topicConfig = resolvedTopicConfig,
            pinnedConn = coordinator.fetchers[partitionNum]!!.pinnedConn,
            intervalMs = client.retentionIntervalMs,
            scope = client.scope
        ).start()
        if (job != null) retentionJobs[partitionNum] = job
    }
}

// Called when partitions are revoked from this consumer
internal fun onPartitionsRevoked(partitions: Set<Int>) {
    for (partitionNum in partitions) {
        retentionJobs.remove(partitionNum)?.cancel()
    }
}
```

## ProducerImpl — Span Wrapping

### Modified produce()

```kotlin
override suspend fun produce(topicName: String, record: ProducerRecord): RecordAddress =
    withContext(Dispatchers.IO) {
        val span = instrumentation.startProduceSpan(topicName)
        try {
            span.makeCurrent().use { scope ->
                val startNanos = System.nanoTime()
                try {
                    connectionManager.withPooledConnection { conn ->
                        produceInternal(conn, topicName, record)
                    }
                } finally {
                    val durationMs = (System.nanoTime() - startNanos) / 1_000_000.0
                    instrumentation.recordProducerLatency(durationMs, topicName)
                }
            }
        } catch (e: Exception) {
            span.setStatus(StatusCode.ERROR)
            span.recordException(e)
            throw e
        } finally {
            span.end()
        }
    }
```

Key: `span.makeCurrent()` ensures `injectTraceContext()` captures THIS span's trace ID.

## PartitionFetcher — Consumer Span

### Modified fetch()

```kotlin
fun fetch(maxRecords: Int): List<ConsumerRecord> {
    // ... existing watermark/committed check ...
    
    // For each record extracted from DB:
    val parentContext = instrumentation.extractTraceContext(rawHeaders)
    val span = instrumentation.startConsumeSpan(
        parentContext, topicName, partitionNum, offset, groupId
    )
    try {
        // ... build ConsumerRecord (strip _otel_ headers) ...
        records.add(record)
    } finally {
        span.end()  // Span ends at record delivery
    }
    
    // ... return records ...
}
```

Span starts at record extraction, ends before return — library-visible delivery only.
