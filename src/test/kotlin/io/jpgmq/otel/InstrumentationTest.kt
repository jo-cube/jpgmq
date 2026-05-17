package io.jpgmq.otel

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.context.Context
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class InstrumentationTest {

    private fun createTestSetup(): Pair<Instrumentation, InMemoryMetricReader> {
        val reader = InMemoryMetricReader.create()
        val meterProvider = SdkMeterProvider.builder()
            .registerMetricReader(reader)
            .build()
        val otel = OpenTelemetrySdk.builder()
            .setMeterProvider(meterProvider)
            .build()
        return Instrumentation(otel) to reader
    }

    private data class TracingSetup(
        val instrumentation: Instrumentation,
        val spanExporter: InMemorySpanExporter,
        val metricReader: InMemoryMetricReader
    )

    private fun createTracingSetup(): TracingSetup {
        val spanExporter = InMemorySpanExporter.create()
        val tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        val metricReader = InMemoryMetricReader.create()
        val meterProvider = SdkMeterProvider.builder()
            .registerMetricReader(metricReader)
            .build()
        val otel = OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .setMeterProvider(meterProvider)
            .build()
        return TracingSetup(Instrumentation(otel), spanExporter, metricReader)
    }

    // ─── recordProducerLatency ──────────────────────────────────────────────

    @Test
    fun `recordProducerLatency records with jpgmq_topic attribute`() {
        val (instr, reader) = createTestSetup()
        instr.recordProducerLatency(42.5, "orders")

        val metrics = reader.collectAllMetrics()
        val latencyMetric = metrics.find { it.name == "jpgmq.producer.latency_ms" }
        assertNotNull(latencyMetric, "Expected jpgmq.producer.latency_ms metric")

        val points = latencyMetric!!.histogramData.points
        assertEquals(1, points.size)
        val point = points.first()
        assertEquals("orders", point.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
    }

    // ─── recordBatchSize ────────────────────────────────────────────────────

    @Test
    fun `recordBatchSize records with jpgmq_topic attribute`() {
        val (instr, reader) = createTestSetup()
        instr.recordBatchSize(10, "events")

        val metrics = reader.collectAllMetrics()
        val batchMetric = metrics.find { it.name == "jpgmq.producer.batch_size" }
        assertNotNull(batchMetric, "Expected jpgmq.producer.batch_size metric")

        val points = batchMetric!!.histogramData.points
        assertEquals(1, points.size)
        val point = points.first()
        assertEquals("events", point.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
    }

    // ─── recordPollLatency ──────────────────────────────────────────────────

    @Test
    fun `recordPollLatency records with topic, group_id, partition attributes`() {
        val (instr, reader) = createTestSetup()
        instr.recordPollLatency(5.0, "orders", "my_group", 2)

        val metrics = reader.collectAllMetrics()
        val pollMetric = metrics.find { it.name == "jpgmq.consumer.poll_latency_ms" }
        assertNotNull(pollMetric, "Expected jpgmq.consumer.poll_latency_ms metric")

        val points = pollMetric!!.histogramData.points
        assertEquals(1, points.size)
        val point = points.first()
        assertEquals("orders", point.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
        assertEquals("my_group", point.attributes.get(AttributeKey.stringKey("jpgmq.group_id")))
        assertEquals(2L, point.attributes.get(AttributeKey.longKey("jpgmq.partition")))
    }

    // ─── recordRebalance ────────────────────────────────────────────────────

    @Test
    fun `recordRebalance uses renamed metric jpgmq_rebalance_count`() {
        val (instr, reader) = createTestSetup()
        instr.recordRebalance("orders", "my_group")

        val metrics = reader.collectAllMetrics()
        assertNull(
            metrics.find { it.name == "jpgmq.consumer.rebalance_total" },
            "Old metric name should not exist"
        )
        val rebalanceMetric = metrics.find { it.name == "jpgmq.rebalance.count" }
        assertNotNull(rebalanceMetric, "Expected jpgmq.rebalance.count metric")

        val points = rebalanceMetric!!.longSumData.points
        assertEquals(1, points.size)
        val point = points.first()
        assertEquals("orders", point.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
        assertEquals("my_group", point.attributes.get(AttributeKey.stringKey("jpgmq.group_id")))
        assertEquals(1L, point.value)
    }

    @Test
    fun `recordRebalance increments counter on repeated calls`() {
        val (instr, reader) = createTestSetup()
        instr.recordRebalance("orders", "grp")
        instr.recordRebalance("orders", "grp")
        instr.recordRebalance("orders", "grp")

        val metrics = reader.collectAllMetrics()
        val rebalanceMetric = metrics.find { it.name == "jpgmq.rebalance.count" }!!
        val point = rebalanceMetric.longSumData.points.first()
        assertEquals(3L, point.value)
    }

    // ─── recordConsumerLag (pre-existing — verify not broken) ───────────────

    @Test
    fun `recordConsumerLag still records with correct attributes`() {
        val (instr, reader) = createTestSetup()
        instr.recordConsumerLag("my_group", "orders", 3, 100)

        val metrics = reader.collectAllMetrics()
        val lagMetric = metrics.find { it.name == "jpgmq.consumer.lag" }
        assertNotNull(lagMetric, "Expected jpgmq.consumer.lag metric")

        val points = lagMetric!!.histogramData.points
        assertEquals(1, points.size)
        val point = points.first()
        assertEquals("my_group", point.attributes.get(AttributeKey.stringKey("jpgmq.group_id")))
        assertEquals("orders", point.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
        assertEquals(3L, point.attributes.get(AttributeKey.longKey("jpgmq.partition")))
    }

    // ─── Attribute isolation — different topics/groups produce separate points ─

    @Test
    fun `metrics with different topic attributes produce separate data points`() {
        val (instr, reader) = createTestSetup()
        instr.recordProducerLatency(1.0, "topic_a")
        instr.recordProducerLatency(2.0, "topic_b")

        val metrics = reader.collectAllMetrics()
        val latencyMetric = metrics.find { it.name == "jpgmq.producer.latency_ms" }!!
        val points = latencyMetric.histogramData.points
        assertEquals(2, points.size, "Different topic attributes should produce separate points")

        val topics = points.map { it.attributes.get(AttributeKey.stringKey("jpgmq.topic")) }.toSet()
        assertEquals(setOf("topic_a", "topic_b"), topics)
    }

    // ─── No-Op Safety ───────────────────────────────────────────────────────

    @Test
    fun `all metric methods are safe no-ops with OpenTelemetry_noop()`() {
        val instr = Instrumentation(OpenTelemetry.noop())

        assertDoesNotThrow {
            instr.recordProducerLatency(1.0, "test")
            instr.recordBatchSize(5, "test")
            instr.recordPollLatency(2.0, "test", "group", 0)
            instr.recordRebalance("test", "group")
            instr.recordConsumerLag("group", "test", 0, 10)
        }
    }

    @Test
    fun `trace context methods are safe no-ops with OpenTelemetry_noop()`() {
        val instr = Instrumentation(OpenTelemetry.noop())

        assertDoesNotThrow {
            val injected = instr.injectTraceContext(mapOf("user-key" to "value"))
            assertTrue(injected.containsKey("user-key"), "User headers should be preserved")

            instr.extractTraceContext(mapOf("_otel_traceparent" to "dummy"))
        }
    }

    // ─── Span Tests (T020) ──────────────────────────────────────────────────

    @Test
    fun `startProduceSpan creates span with correct name, kind, and topic attribute`() {
        val setup = createTracingSetup()
        val span = setup.instrumentation.startProduceSpan("orders")
        span.end()

        val spans = setup.spanExporter.finishedSpanItems
        assertEquals(1, spans.size)
        val exported = spans[0]
        assertEquals("jpgmq.produce", exported.name)
        assertEquals(SpanKind.PRODUCER, exported.kind)
        assertEquals("orders", exported.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
    }

    @Test
    fun `startConsumeSpan creates child span with correct attributes`() {
        val setup = createTracingSetup()

        // Create a parent span to simulate producer context
        val parentSpan = setup.instrumentation.startProduceSpan("events")
        val parentContext = Context.current().with(parentSpan)
        parentSpan.end()

        // Create child consumer span
        val consumeSpan = setup.instrumentation.startConsumeSpan(
            parentContext, "events", 2, 42L, "my_group"
        )
        consumeSpan.end()

        val spans = setup.spanExporter.finishedSpanItems
        assertEquals(2, spans.size)

        val produceSpanData = spans.find { it.name == "jpgmq.produce" }!!
        val consumeSpanData = spans.find { it.name == "jpgmq.consume" }!!

        // Verify child relationship
        assertEquals(produceSpanData.traceId, consumeSpanData.traceId, "Same trace ID")
        assertEquals(
            produceSpanData.spanId, consumeSpanData.parentSpanId,
            "Consumer span is child of producer span"
        )

        // Verify consumer span attributes
        assertEquals(SpanKind.CONSUMER, consumeSpanData.kind)
        assertEquals("events", consumeSpanData.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
        assertEquals(2L, consumeSpanData.attributes.get(AttributeKey.longKey("jpgmq.partition")))
        assertEquals(42L, consumeSpanData.attributes.get(AttributeKey.longKey("jpgmq.offset")))
        assertEquals("my_group", consumeSpanData.attributes.get(AttributeKey.stringKey("jpgmq.group_id")))
    }

    @Test
    fun `startConsumeSpan with root context creates rootless span (no parent)`() {
        val setup = createTracingSetup()

        val span = setup.instrumentation.startConsumeSpan(
            Context.root(), "orders", 0, 1L, "grp"
        )
        span.end()

        val spans = setup.spanExporter.finishedSpanItems
        assertEquals(1, spans.size)
        assertEquals("jpgmq.consume", spans[0].name)
        // Parent span ID should be invalid (all zeros) for root context
        assertEquals("0000000000000000", spans[0].parentSpanId)
    }

    @Test
    fun `span methods are safe no-ops with OpenTelemetry_noop()`() {
        val instr = Instrumentation(OpenTelemetry.noop())

        assertDoesNotThrow {
            val span = instr.startProduceSpan("test_topic")
            span.end()

            val consumeSpan = instr.startConsumeSpan(
                Context.root(), "test_topic", 0, 1L, "grp"
            )
            consumeSpan.end()
        }
    }
}
