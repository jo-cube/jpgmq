package io.jpgmq.otel

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongHistogram
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.TextMapGetter
import io.opentelemetry.context.propagation.TextMapSetter

/**
 * Manages OpenTelemetry instrumentation for jpgmq.
 *
 * Phase 2 scope:
 *   - Producer metrics: latency_ms histogram, batch_size histogram
 *   - Trace context injection into message headers (_otel_ prefix)
 *   - Trace context extraction from message headers (for future consumer use)
 *
 * No-op behavior: If OpenTelemetry.noop() is provided (or GlobalOpenTelemetry
 * is unconfigured), all operations become no-ops with zero overhead.
 *
 * @param otel The OpenTelemetry instance (from application configuration).
 */
class Instrumentation(private val otel: OpenTelemetry) {

    private val meter = otel.getMeter("io.jpgmq")

    private val latencyHistogram: DoubleHistogram = meter
        .histogramBuilder("jpgmq.producer.latency_ms")
        .setDescription("End-to-end produce/produceBatch duration")
        .setUnit("ms")
        .build()

    private val batchSizeHistogram: LongHistogram = meter
        .histogramBuilder("jpgmq.producer.batch_size")
        .setDescription("Number of records per batch flush")
        .setUnit("records")
        .ofLongs()
        .build()

    /**
     * Inject current trace context into message headers.
     * Adds _otel_traceparent and _otel_tracestate keys.
     *
     * @param headers The user-provided headers map.
     * @return New map with trace context keys added (original keys preserved).
     */
    fun injectTraceContext(headers: Map<String, String>): Map<String, String> {
        val mutable = headers.toMutableMap()
        val propagator = otel.propagators.textMapPropagator
        propagator.inject(Context.current(), mutable, HeaderMapSetter)
        return mutable
    }

    /**
     * Extract trace context from message headers.
     * Strips _otel_ prefix before passing to W3C propagator.
     *
     * @param headers Headers read from the database (includes _otel_ keys).
     * @return The extracted OTel Context (for creating child spans).
     */
    fun extractTraceContext(headers: Map<String, String>): Context {
        val propagator = otel.propagators.textMapPropagator
        return propagator.extract(Context.current(), headers, HeaderMapGetter)
    }

    /**
     * Record producer latency for a single produce or batch operation.
     * @param durationMs Wall-clock time of the produce operation in milliseconds.
     */
    fun recordProducerLatency(durationMs: Double) {
        latencyHistogram.record(durationMs)
    }

    /**
     * Record batch size for a produceBatch operation.
     * @param size Number of records in the batch.
     */
    fun recordBatchSize(size: Long) {
        batchSizeHistogram.record(size)
    }

    /**
     * TextMapSetter that stores trace context with _otel_ prefix.
     */
    private object HeaderMapSetter : TextMapSetter<MutableMap<String, String>> {
        override fun set(carrier: MutableMap<String, String>?, key: String, value: String) {
            carrier?.put("_otel_$key", value)
        }
    }

    /**
     * TextMapGetter that reads trace context from _otel_ prefixed keys.
     */
    private object HeaderMapGetter : TextMapGetter<Map<String, String>> {
        override fun keys(carrier: Map<String, String>): Iterable<String> {
            return carrier.keys
                .filter { it.startsWith("_otel_") }
                .map { it.removePrefix("_otel_") }
        }

        override fun get(carrier: Map<String, String>?, key: String): String? {
            return carrier?.get("_otel_$key")
        }
    }
}
