package io.jpgmq.otel

import io.jpgmq.JpgmqClient
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.TopicConfig
import io.jpgmq.consumer.ConsumerConfig
import io.jpgmq.producer.ProducerRecord
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.propagation.ContextPropagators
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID

/**
 * T021: OTel integration test — verifies end-to-end trace propagation
 * through the database (produce → headers stored → consume → child span created).
 */
@Tag("integration")
class OTelIntegrationTest {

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
    fun `produce span creates child consume span via DB header propagation`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce a single record
        val producer = client.producer()
        producer.produce(topicName, ProducerRecord(key = "hello".toByteArray(), value = "world".toByteArray()))
        producer.close()

        // Consume the record
        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 3000))
        val records = consumer.poll()
        assertEquals(1, records.size, "Should consume 1 record")
        consumer.close()

        // Verify span relationships
        val spans = spanExporter.finishedSpanItems
        val produceSpans = spans.filter { it.name == "jpgmq.produce" }
        val consumeSpans = spans.filter { it.name == "jpgmq.consume" }

        assertEquals(1, produceSpans.size, "Should have exactly 1 produce span")
        assertEquals(1, consumeSpans.size, "Should have exactly 1 consume span")

        val produceSpan = produceSpans.first()
        val consumeSpan = consumeSpans.first()

        // Same trace ID means trace context was propagated through DB headers
        assertEquals(produceSpan.traceId, consumeSpan.traceId, "Trace IDs must match (propagated via DB)")

        // Consumer span is child of producer span
        assertEquals(produceSpan.spanId, consumeSpan.parentSpanId, "Consumer span must be child of producer span")

        // Verify span kinds
        assertEquals(SpanKind.PRODUCER, produceSpan.kind)
        assertEquals(SpanKind.CONSUMER, consumeSpan.kind)
    }

    @Test
    fun `_otel_ headers are stripped from ConsumerRecord`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        // Produce with custom user headers alongside the injected _otel_ headers
        val producer = client.producer()
        producer.produce(
            topicName,
            ProducerRecord(
                key = "k".toByteArray(),
                value = "v".toByteArray(),
                headers = mapOf("X-Custom" to "myvalue", "another" to "header")
            )
        )
        producer.close()

        // Consume
        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 3000))
        val records = consumer.poll()
        assertEquals(1, records.size)
        consumer.close()

        val record = records.first()

        // User headers should be present
        assertEquals("myvalue", record.headers["X-Custom"])
        assertEquals("header", record.headers["another"])

        // No _otel_ prefixed headers should be visible to the application
        val otelHeaders = record.headers.keys.filter { it.startsWith("_otel_") }
        assertTrue(otelHeaders.isEmpty(), "No _otel_ headers should be exposed to application, found: $otelHeaders")
    }

    @Test
    fun `produce span attributes include topic and partition`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 2))

        val producer = client.producer()
        producer.produce(topicName, ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray()))
        producer.close()

        val spans = spanExporter.finishedSpanItems
        val produceSpan = spans.first { it.name == "jpgmq.produce" }

        assertEquals(topicName, produceSpan.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
        assertNotNull(produceSpan.attributes.get(AttributeKey.longKey("jpgmq.partition")))
        assertNotNull(produceSpan.attributes.get(AttributeKey.longKey("jpgmq.offset")))
    }

    @Test
    fun `consume span attributes include topic, group_id, partition, and offset`() = runBlocking {
        val topicName = uniqueTopic()
        val groupId = uniqueGroup()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))
        client.admin.createConsumerGroup(
            ConsumerGroupConfig(groupId = groupId, topicName = topicName, initialOffset = InitialOffset.EARLIEST, rebalanceDelayMs = 0)
        )

        val producer = client.producer()
        producer.produce(topicName, ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray()))
        producer.close()

        val consumer = client.consumer(ConsumerConfig(groupId = groupId, topicName = topicName, pollTimeoutMs = 3000))
        consumer.poll()
        consumer.close()

        val spans = spanExporter.finishedSpanItems
        val consumeSpan = spans.first { it.name == "jpgmq.consume" }

        assertEquals(topicName, consumeSpan.attributes.get(AttributeKey.stringKey("jpgmq.topic")))
        assertEquals(groupId, consumeSpan.attributes.get(AttributeKey.stringKey("jpgmq.group_id")))
        assertNotNull(consumeSpan.attributes.get(AttributeKey.longKey("jpgmq.partition")))
        assertNotNull(consumeSpan.attributes.get(AttributeKey.longKey("jpgmq.offset")))
    }
}
