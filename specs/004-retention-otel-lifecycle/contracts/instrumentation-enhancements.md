# Contract: Instrumentation Enhancements (Phase 4)

**Package**: `io.jpgmq.otel`  
**Type**: Public class (shared singleton via JpgmqClient)

## Additions to Existing Contract

The existing `Instrumentation` class is enhanced with tracing capabilities and metric attribute enrichment.

### New Fields

```kotlin
class Instrumentation(private val otel: OpenTelemetry) {
    // Existing
    private val meter = otel.getMeter("io.jpgmq")
    
    // NEW: Tracer for span creation
    private val tracer: Tracer = otel.getTracer("io.jpgmq", "1.0.0")
    
    // ... existing metrics unchanged ...
}
```

### New Methods

```kotlin
/**
 * Start a producer span named "jpgmq.produce".
 * Caller MUST end the span after DB commit/rollback.
 *
 * @param topicName Topic being produced to.
 * @return A started Span. Caller must call span.end() in a finally block.
 */
fun startProduceSpan(topicName: String): Span

/**
 * Start a consumer span named "jpgmq.consume" as a child of the
 * extracted producer context.
 *
 * @param parentContext The OTel context extracted from record headers.
 * @param topicName Topic being consumed from.
 * @param partitionNum Partition number.
 * @param offset Record offset.
 * @param groupId Consumer group ID.
 * @return A started Span. Caller must call span.end() after record delivery.
 */
fun startConsumeSpan(
    parentContext: Context,
    topicName: String,
    partitionNum: Int,
    offset: Long,
    groupId: String
): Span
```

### Modified Methods — Attribute Enrichment

```kotlin
/**
 * Record producer latency with topic attribute.
 * CHANGED: Now accepts topicName parameter.
 */
fun recordProducerLatency(durationMs: Double, topicName: String)

/**
 * Record batch size with topic attribute.
 * CHANGED: Now accepts topicName parameter.
 */
fun recordBatchSize(size: Long, topicName: String)

/**
 * Record poll latency with full consumer attributes.
 * CHANGED: Now accepts topicName, groupId, partitionNum parameters.
 */
fun recordPollLatency(durationMs: Double, topicName: String, groupId: String, partitionNum: Int)

/**
 * Increment rebalance counter with group/topic attributes.
 * CHANGED: Now accepts topicName, groupId parameters.
 * RENAMED: from recordRebalance() — metric renamed from rebalance_total to rebalance.count.
 */
fun recordRebalance(topicName: String, groupId: String)
```

### Metric Rename

| Old Name | New Name | Reason |
|----------|----------|--------|
| `jpgmq.consumer.rebalance_total` | `jpgmq.rebalance.count` | Align with LLD §10 naming convention |

## Behavioral Contract

### Span Lifecycle
- `startProduceSpan()` creates and starts a span. The span's context becomes `Context.current()` so that `injectTraceContext()` propagates the span's trace ID.
- `startConsumeSpan()` creates a span with `parentContext` as the parent link, ensuring trace continuity across producer→consumer.
- Both methods return the `Span` object. Callers MUST call `span.end()` in a `finally` block.
- On exception: callers should call `span.setStatus(StatusCode.ERROR)` and `span.recordException(e)` before `span.end()`.

### No-Op Safety
- When `OpenTelemetry.noop()` is provided, all span/metric operations are no-ops.
- No exceptions, no degradation, no null pointer issues.

### Attribute Naming Convention
- All attributes use `jpgmq.` prefix: `jpgmq.topic`, `jpgmq.partition`, `jpgmq.offset`, `jpgmq.group_id`.
- Consistent with existing `recordConsumerLag()` attribute naming.
