package io.jpgmq.e2e

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.TopicConfig
import io.jpgmq.consumer.ConsumerConfig
import io.jpgmq.producer.ProducerRecord
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.propagation.ContextPropagators
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID

/**
 * T028: Distributed tracing E2E test — produce records with in-memory OTel SDK,
 * consume them, verify each consumer span's trace ID matches the producer span's
 * trace ID and parent-child relationship holds.
 */
@Tag("integration")
class DistributedTracingE2ETest {

    private lateinit var client: JpgmqClient
    private lateinit var dataSource: PGSimpleDataSource
    private lateinit var spanExporter: InMemorySpanExporter

    @BeforeEach
    fun setUp() {
        dataSource = PGSimpleDataSource().apply {
            serverNames = arrayOf("localhost")
            portNumbers = intArrayOf(5433)
            databaseName = "jpgmq_test"
            user = "jpgmq"
            password = "jpgmq"
        }

        // Set up in-memory OTel SDK for testing
        spanExporter = InMemorySpanExporter.create()
        val tracerProvider = SdkTracerProvider.builder()
            .addSpanProcessor(SimpleSpanProcessor.create(spanExporter))
            .build()
        val otel = OpenTelemetrySdk.builder()
            .setTracerProvider(tracerProvider)
            .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
            .build()

        client = JpgmqClient.Builder()
            .dataSource(dataSource)
            .openTelemetry(otel)
            .build()
    }

    @AfterEach
    fun tearDown() {
        client.close()
        spanExporter.reset()
    }

    private fun uniqueTopic() = "test_${UUID.randomUUID().toString().replace("-", "").take(12)}"
    private fun uniqueGroup() = "group_${UUID.randomUUID().toString().replace("-", "").take(12)}"

    @Test
    fun `consumer spans are children of producer spans with matching trace IDs`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce 3 records
        val producer = client.producer()
        repeat(3) { i ->
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }
        producer.close()

        // Consume all 3 records
        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 2000))
        val records = consumer.poll()
        assertEquals(3, records.size)
        consumer.close()

        // Analyze spans from the in-memory exporter
        val spans = spanExporter.finishedSpanItems

        // Should have produce spans and consume spans
        val produceSpans = spans.filter { it.name == "jpgmq.produce" && it.kind == SpanKind.PRODUCER }
        val consumeSpans = spans.filter { it.name == "jpgmq.consume" && it.kind == SpanKind.CONSUMER }

        assertEquals(3, produceSpans.size, "Should have 3 produce spans (one per record)")
        assertEquals(3, consumeSpans.size, "Should have 3 consume spans (one per record)")

        // Each consume span should share a trace ID with a produce span
        val produceTraceIds = produceSpans.map { it.traceId }.toSet()
        for (consumeSpan in consumeSpans) {
            assertTrue(
                consumeSpan.traceId in produceTraceIds,
                "Consumer span trace ID ${consumeSpan.traceId} should match a producer trace ID"
            )
        }

        // Each consume span should have a parent span ID matching a produce span ID
        val produceSpanIds = produceSpans.map { it.spanId }.toSet()
        for (consumeSpan in consumeSpans) {
            assertTrue(
                consumeSpan.parentSpanId in produceSpanIds,
                "Consumer span parent ${consumeSpan.parentSpanId} should reference a producer span"
            )
        }

        // Verify produce spans have PRODUCER kind and topic attribute
        for (span in produceSpans) {
            assertEquals(SpanKind.PRODUCER, span.kind)
            assertEquals(topicName, span.attributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("jpgmq.topic")))
        }

        // Verify consume spans have CONSUMER kind and correct attributes
        for (span in consumeSpans) {
            assertEquals(SpanKind.CONSUMER, span.kind)
            assertEquals(topicName, span.attributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("jpgmq.topic")))
            assertEquals(groupId, span.attributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("jpgmq.group_id")))
            assertNotNull(span.attributes.get(io.opentelemetry.api.common.AttributeKey.longKey("jpgmq.offset")))
        }
    }

    @Test
    fun `trace context headers stored in DB with _otel_ prefix`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Produce a record
        val producer = client.producer()
        val addr = producer.produce(topicName, ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray()))
        producer.close()

        // Verify _otel_ headers are stored in the DB
        val table = "topic_${topicName}_p${addr.partitionNum}"
        dataSource.connection.use { conn ->
            conn.prepareStatement("""SELECT headers FROM "$table" WHERE "offset" = ?""").use { stmt ->
                stmt.setLong(1, addr.offset)
                stmt.executeQuery().use { rs ->
                    assertTrue(rs.next())
                    val headersJson = rs.getString("headers")
                    assertNotNull(headersJson)
                    // Should contain _otel_traceparent key
                    assertTrue(
                        headersJson.contains("_otel_traceparent"),
                        "Headers should contain _otel_traceparent but got: $headersJson"
                    )
                }
            }
        }
    }
}
