package io.jpgmq.otel

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.metrics.LongHistogram
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.Tracer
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
    private val tracer: Tracer = otel.getTracer("io.jpgmq", "1.0.0")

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

    // ─── Consumer Metrics ───────────────────────────────────────────────────────

    private val consumerLagGauge: LongHistogram = meter
        .histogramBuilder("jpgmq.consumer.lag")
        .setDescription("Consumer lag per partition (watermark - committed)")
        .setUnit("records")
        .ofLongs()
        .build()

    private val pollLatencyHistogram: DoubleHistogram = meter
        .histogramBuilder("jpgmq.consumer.poll_latency_ms")
        .setDescription("End-to-end poll() duration including wait")
        .setUnit("ms")
        .build()

    private val rebalanceCounter: LongCounter = meter
        .counterBuilder("jpgmq.rebalance.count")
        .setDescription("Number of rebalance rounds executed")
        .build()

    // ─── Trace Spans ──────────────────────────────────────────────────────────

    /**
     * Start a producer span named "jpgmq.produce".
     * Caller MUST end the span after DB commit/rollback.
     *
     * @param topicName Topic being produced to.
     * @return A started Span. Caller must call span.end() in a finally block.
     */
    fun startProduceSpan(topicName: String): Span {
        return tracer.spanBuilder("jpgmq.produce")
            .setSpanKind(SpanKind.PRODUCER)
            .setAttribute(AttributeKey.stringKey("jpgmq.topic"), topicName)
            .startSpan()
    }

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
    ): Span {
        return tracer.spanBuilder("jpgmq.consume")
            .setSpanKind(SpanKind.CONSUMER)
            .setParent(parentContext)
            .setAttribute(AttributeKey.stringKey("jpgmq.topic"), topicName)
            .setAttribute(AttributeKey.longKey("jpgmq.partition"), partitionNum.toLong())
            .setAttribute(AttributeKey.longKey("jpgmq.offset"), offset)
            .setAttribute(AttributeKey.stringKey("jpgmq.group_id"), groupId)
            .startSpan()
    }

    // ─── Trace Context Propagation ──────────────────────────────────────────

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
     * @param topicName Topic being produced to.
     */
    fun recordProducerLatency(durationMs: Double, topicName: String) {
        val attrs = Attributes.of(
            AttributeKey.stringKey("jpgmq.topic"), topicName
        )
        latencyHistogram.record(durationMs, attrs)
    }

    /**
     * Record batch size for a produceBatch operation.
     * @param size Number of records in the batch.
     * @param topicName Topic being produced to.
     */
    fun recordBatchSize(size: Long, topicName: String) {
        val attrs = Attributes.of(
            AttributeKey.stringKey("jpgmq.topic"), topicName
        )
        batchSizeHistogram.record(size, attrs)
    }

    /**
     * Record consumer lag for a partition.
     * Emitted after each successful fetch.
     */
    fun recordConsumerLag(groupId: String, topicName: String, partitionNum: Int, lag: Long) {
        val attrs = Attributes.of(
            AttributeKey.stringKey("jpgmq.group_id"), groupId,
            AttributeKey.stringKey("jpgmq.topic"), topicName,
            AttributeKey.longKey("jpgmq.partition"), partitionNum.toLong()
        )
        consumerLagGauge.record(lag, attrs)
    }

    /**
     * Record poll() latency including timeout waiting.
     * @param durationMs Wall-clock time of the poll/fetch operation in milliseconds.
     * @param topicName Topic being consumed from.
     * @param groupId Consumer group ID.
     * @param partitionNum Partition number.
     */
    fun recordPollLatency(durationMs: Double, topicName: String, groupId: String, partitionNum: Int) {
        val attrs = Attributes.of(
            AttributeKey.stringKey("jpgmq.topic"), topicName,
            AttributeKey.stringKey("jpgmq.group_id"), groupId,
            AttributeKey.longKey("jpgmq.partition"), partitionNum.toLong()
        )
        pollLatencyHistogram.record(durationMs, attrs)
    }

    /**
     * Increment the rebalance counter with group/topic attributes.
     * Called once per rebalance round executed by this consumer.
     * @param topicName Topic the consumer group is subscribed to.
     * @param groupId Consumer group ID.
     */
    fun recordRebalance(topicName: String, groupId: String) {
        val attrs = Attributes.of(
            AttributeKey.stringKey("jpgmq.topic"), topicName,
            AttributeKey.stringKey("jpgmq.group_id"), groupId
        )
        rebalanceCounter.add(1, attrs)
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
