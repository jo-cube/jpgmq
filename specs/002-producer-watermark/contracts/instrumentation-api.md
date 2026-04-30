# Contract: Instrumentation (OTel) Interface

**Package**: `io.jpgmq.otel`  
**Type**: Kotlin class (public API for library consumers configuring OTel)

## Instrumentation.kt

```kotlin
package io.jpgmq.otel

import io.opentelemetry.api.OpenTelemetry

/**
 * Manages OpenTelemetry instrumentation for jpgmq.
 *
 * Phase 2 scope:
 *   - Producer metrics: latency_ms histogram, batch_size histogram
 *   - Trace context injection into message headers (_otel_ prefix)
 *   - Trace context extraction from message headers (for future consumer use)
 *
 * Deferred to later phases:
 *   - Per-produce tracing spans
 *   - Consumer metrics (lag, poll_latency)
 *   - Rebalance counter
 *
 * No-op behavior: If OpenTelemetry.noop() is provided (or GlobalOpenTelemetry
 * is unconfigured), all operations become no-ops with zero overhead.
 *
 * @param otel The OpenTelemetry instance (from application configuration).
 */
class Instrumentation(otel: OpenTelemetry) {

    /**
     * Inject current trace context into message headers.
     * Adds _otel_traceparent and _otel_tracestate keys.
     *
     * @param headers The user-provided headers map.
     * @return New map with trace context keys added (original keys preserved).
     */
    fun injectTraceContext(headers: Map<String, String>): Map<String, String> = TODO()

    /**
     * Extract trace context from message headers.
     * Strips _otel_ prefix before passing to W3C propagator.
     *
     * @param headers Headers read from the database (includes _otel_ keys).
     * @return The extracted OTel Context (for creating child spans).
     */
    fun extractTraceContext(headers: Map<String, String>): io.opentelemetry.context.Context = TODO()

    /**
     * Record producer latency for a single produce or batch operation.
     * @param durationMs Wall-clock time of the produce operation in milliseconds.
     */
    fun recordProducerLatency(durationMs: Double): Unit = TODO()

    /**
     * Record batch size for a produceBatch operation.
     * @param size Number of records in the batch.
     */
    fun recordBatchSize(size: Long): Unit = TODO()
}
```

---

## Metrics Emitted (Phase 2)

| Metric | Type | Unit | Description |
|--------|------|------|-------------|
| `jpgmq.producer.latency_ms` | Histogram | ms | End-to-end produce/produceBatch duration |
| `jpgmq.producer.batch_size` | Histogram (long) | records | Number of records per batch flush |

## Header Key Conventions

| Key Pattern | Owner | Purpose |
|-------------|-------|---------|
| `_otel_traceparent` | Library (auto-injected) | W3C Trace Context traceparent |
| `_otel_tracestate` | Library (auto-injected) | W3C Trace Context tracestate |
| Any other `_otel_*` | Reserved | Future library use |
| All other keys | Application | User-defined metadata |
