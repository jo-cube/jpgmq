package io.github.jocube.jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.context.Context
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.samplers.Sampler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Job
import kotlinx.coroutines.async
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CancellationException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

class TelemetryIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private lateinit var sdk: OpenTelemetrySdk
    private lateinit var spans: InMemorySpanExporter
    private lateinit var metrics: InMemoryMetricReader
    private val consumers = mutableListOf<Consumer>()

    @BeforeEach fun initialize() {
        GlobalOpenTelemetry.resetForTest()
        install()
        database = TestDatabase(); source = database.dataSource(); Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("telemetry", 2, retention = Duration.ofMillis(1))) }
    }

    private fun install(sampler: Sampler = Sampler.alwaysOn()) {
        spans = InMemorySpanExporter.create(); metrics = InMemoryMetricReader.create()
        sdk = OpenTelemetrySdk.builder()
            .setTracerProvider(SdkTracerProvider.builder().setSampler(sampler).addSpanProcessor(SimpleSpanProcessor.create(spans)).build())
            .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metrics).build()).build()
        GlobalOpenTelemetry.set(sdk)
    }

    @AfterEach fun cleanup() {
        try { consumers.forEach { try { it.close() } catch (_: ConsumerFailedException) { } } }
        finally { sdk.close(); GlobalOpenTelemetry.resetForTest(); database.close() }
    }

    @Test fun `a synchronous batch propagates its send span and the receive span links to it`() {
        val parent = sdk.getTracer("application").spanBuilder("request").startSpan()
        val binary = listOf(Header("repeat", byteArrayOf(-1, 0)), Header("repeat", byteArrayOf(2)),
            Header("traceparent", byteArrayOf(-1)), Header("jpgmq.otel.traceparent", byteArrayOf(0)))
        parent.makeCurrent().use {
            Publisher(source, topic).publish(listOf(PublishRecord(byteArrayOf(1), headers = binary, partition = 0), PublishRecord(null, partition = 1)))
            assertEquals(parent.spanContext, Span.current().spanContext)
        }
        val send = spans.finishedSpanItems.single { it.name == "publish telemetry" }
        assertEquals(parent.spanContext.spanId, send.parentSpanId)
        assertEquals(SpanKind.PRODUCER, send.kind)
        assertTrue(send.links.isEmpty())
        val consumer = consumer()
        val batch = consumer.poll(wait = Duration.ZERO)
        assertEquals(2, batch.records.size)
        assertEquals(binary, batch.records.first().headers.take(binary.size))
        assertTrue(batch.records.all { traceparent(it).contains(send.spanContext.spanId) })
        val receive = spans.finishedSpanItems.single { it.name == "poll telemetry" }
        assertEquals(SpanKind.CLIENT, receive.kind)
        assertEquals(listOf(send.spanContext.remote()), receive.links.map { it.spanContext })
        consumer.commit(batch); consumer.commit(batch)
        assertEquals(2L, counter("messaging.client.sent.messages"))
        assertEquals(2L, counter("messaging.client.consumed.messages"))
        parent.end()
    }

    @Test fun `async captures distinct submission origins and counts injected bytes before admission`() = runBlocking<Unit> {
        val origins = List(2) { sdk.getTracer("application").spanBuilder("origin_$it").startSpan() }
        val input = PublishRecord(byteArrayOf(7), headers = listOf(Header("same", byteArrayOf(0)), Header("same", byteArrayOf(-1))), partition = 0)
        val config = AsyncPublisherConfig(maxBatchRecords = 2, maxBatchBytes = 512, linger = Duration.ofSeconds(30), maxBufferedBytes = 1024)
        AsyncPublisher(source, topic, config).use { producer ->
            val pending = origins.map { origin -> origin.makeCurrent().use { producer.submit(input) } }
            pending.forEach { it.await() }; producer.shutdown()
        }
        val batch = consumer().poll(wait = Duration.ZERO)
        assertEquals(origins.map { it.spanContext.spanId }, batch.records.map { traceparent(it).split('-')[2] })
        assertTrue(batch.records.all { it.headers.take(2) == input.headers })
        assertEquals(2, spans.finishedSpanItems.single { it.name == "publish telemetry" }.links.size)
        assertEquals(origins.map { it.spanContext.remote() }.toSet(), spans.finishedSpanItems.single { it.name == "poll telemetry" }.links.map { it.spanContext }.toSet())
        assertEquals(2L, counter("messaging.client.sent.messages"))
        origins.forEach { it.end() }
    }

    @Test fun `root async records use their batch context and honor exact metadata byte bounds`() = runBlocking<Unit> {
        val bytes = 5L + 1 + 8 + "jpgmq.otel.traceparent".length + 55
        val config = AsyncPublisherConfig(maxBatchRecords = 8, maxBatchBytes = bytes * 2, linger = Duration.ofSeconds(30), maxBufferedBytes = bytes * 2)
        AsyncPublisher(source, topic, config).use { producer ->
            val a = producer.submit(PublishRecord(byteArrayOf(1), partition = 0))
            val b = producer.submit(PublishRecord(byteArrayOf(2), partition = 0))
            a.await(); b.await(); producer.shutdown()
        }
        val send = spans.finishedSpanItems.single { it.name == "publish telemetry" }
        val batch = consumer().poll(wait = Duration.ZERO)
        assertTrue(batch.records.all { traceparent(it).contains(send.spanContext.spanId) })
        assertEquals(listOf((bytes * 2).toString()), database.query("SELECT sum(octet_length(value)+octet_length(headers)) FROM jpgmq.topic_${topic.id} GROUP BY xmin"))
    }

    @Test fun `custom message creation contexts survive a synchronous batch unchanged`() {
        val contexts = List(2) { sdk.getTracer("application").spanBuilder("custom_$it").startSpan() }
        val inputs = contexts.map { span -> Telemetry.capturedIn(span) }
        Publisher(source, topic).publish(inputs)
        val batch = consumer().poll(wait = Duration.ZERO)
        assertEquals(contexts.map { it.spanContext.spanId }, batch.records.map { traceparent(it).split('-')[2] })
        assertEquals(contexts.map { it.spanContext.remote() }.toSet(), spans.finishedSpanItems.single { it.name == "publish telemetry" }.links.map { it.spanContext }.toSet())
        contexts.forEach { it.end() }
    }

    @Test fun `unsampled contexts propagate without exported spans or losing metrics`() {
        sdk.close(); GlobalOpenTelemetry.resetForTest(); install(Sampler.alwaysOff())
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(9), partition = 0))
        val batch = consumer().poll(wait = Duration.ZERO)
        assertEquals(0, traceparent(batch.records.single()).takeLast(2).toInt(16) and 1)
        assertTrue(spans.finishedSpanItems.isEmpty())
        assertEquals(1L, counter("messaging.client.sent.messages"))
    }

    @Test fun `default exported duration histograms distinguish millisecond messaging operations`() {
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1)))
        val points = metrics.collectAllMetrics().single { it.name == "messaging.client.operation.duration" }.histogramData.points
        assertTrue(points.all { point -> point.boundaries.any { it > 0 && it <= 0.005 } }, "Default SDK buckets must resolve normal millisecond operations rather than grouping all calls below five seconds.")
    }

    @Test fun `absent telemetry neither changes headers nor freezes global SDK registration`() {
        GlobalOpenTelemetry.resetForTest()
        val input = PublishRecord(byteArrayOf(1), headers = listOf(Header("x", byteArrayOf(-1))))
        Publisher(source, topic).publish(input)
        assertFalse(GlobalOpenTelemetry.isSet())
        GlobalOpenTelemetry.set(sdk)
        assertEquals(input.headers, consumer().poll(wait = Duration.ZERO).records.single().headers)
    }

    @ParameterizedTest @ValueSource(strings = ["spanBuilder", "record", "end", "addLink"])
    fun `broken instrumentation cannot change publication consumption or context restoration`(method: String) {
        GlobalOpenTelemetry.resetForTest(); GlobalOpenTelemetry.set(faulty(sdk, method))
        val parent = sdk.getTracer("application").spanBuilder("safe").startSpan()
        parent.makeCurrent().use {
            assertEquals(0L, Publisher(source, topic).publish(PublishRecord(byteArrayOf(8), partition = 0)).offset)
            val consumer = consumer()
            val batch = consumer.poll(wait = Duration.ZERO)
            assertEquals(1, batch.records.size); consumer.commit(batch)
            assertEquals(parent.spanContext, Span.current().spanContext)
        }
        parent.end()
        assertEquals(listOf("1", "0"), database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
    }

    @Test fun `producer errors and stale consumer ownership remain distinguishable without metric identifiers`() {
        database.execute("ALTER TABLE jpgmq.topic_${topic.id} ADD CHECK(value<>decode('ff','hex'))")
        val failed = assertThrows(PublicationException::class.java) { Publisher(source, topic).publish(PublishRecord(byteArrayOf(-1))) }
        assertEquals(PublicationOutcome.NOT_COMMITTED, failed.outcome)
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        val c = consumer(); val batch = c.poll(wait = Duration.ZERO)
        database.execute("UPDATE jpgmq.group_assignments SET generation=generation+1")
        assertThrows(OwnershipLostException::class.java) { c.commit(batch) }
        val errors = spans.finishedSpanItems.filter { it.status.statusCode == StatusCode.ERROR }
        assertTrue(errors.any { it.attributes.get(AttributeKey.stringKey("error.type")) == "publication_not_committed" })
        assertTrue(errors.any { it.attributes.get(AttributeKey.stringKey("error.type")) == "ownership_lost" })
        val points = metrics.collectAllMetrics().flatMap { it.data.points }
        val keys = points.flatMap { it.attributes.asMap().keys }.map { it.key }.toSet()
        assertTrue(keys.all { it in setOf("messaging.system.name", "messaging.operation.name", "messaging.operation.type", "error.type") }, keys.toString())
        assertEquals(1L, counter("messaging.client.sent.messages"))
    }

    enum class Operation { READ, OWNERSHIP, PROGRESS, RENEW }
    enum class Signal { CLOSE, CANCEL, TERMINATE }

    @Timeout(30)
    @ParameterizedTest
    @CsvSource(
        "READ,CLOSE", "READ,CANCEL", "OWNERSHIP,CLOSE", "OWNERSHIP,CANCEL", "READ,TERMINATE",
        "PROGRESS,CLOSE", "PROGRESS,CANCEL", "RENEW,CLOSE", "RENEW,CANCEL",
    )
    fun `blocked consumer operations distinguish shutdown from database failure`(operation: Operation, signal: Signal) {
        val parent = Job()
        val client = Consumer(source, topic, GroupConfig("group", InitialOffset.EARLIEST), CoroutineScope(parent))
            .also(consumers::add)
        val error = try {
            source.connection.use { gate ->
                gate.autoCommit = false
                val blocker = gate.createStatement().use { statement ->
                    statement.execute(when (operation) {
                        Operation.READ -> "LOCK TABLE jpgmq.topic_${topic.id} IN ACCESS EXCLUSIVE MODE"
                        Operation.OWNERSHIP, Operation.RENEW -> "SELECT id FROM jpgmq.consumer_groups FOR UPDATE"
                        Operation.PROGRESS -> "LOCK TABLE jpgmq.group_assignments IN ACCESS EXCLUSIVE MODE"
                    })
                    statement.executeQuery("SELECT pg_backend_pid()").use { it.next(); it.getInt(1) }
                }
                Executors.newFixedThreadPool(2).use { workers ->
                    val call = workers.submit {
                        when (operation) {
                            Operation.READ, Operation.OWNERSHIP -> client.poll(wait = Duration.ZERO)
                            Operation.PROGRESS -> client.bootstrapProgress()
                            Operation.RENEW -> client.renewBootstrap()
                        }
                    }
                    val stopping: Future<*>
                    val failure = try {
                        val backend = blockedBackend(blocker)
                        stopping = workers.submit {
                            when (signal) {
                                Signal.CLOSE -> client.close()
                                Signal.CANCEL -> runBlocking { parent.cancelAndJoin() }
                                Signal.TERMINATE -> database.executeAsAdmin("SELECT pg_terminate_backend($backend)")
                            }
                        }
                        assertThrows(ExecutionException::class.java) { call.get(4, TimeUnit.SECONDS) }
                    } finally {
                        // Leave needs the group lock, so release it as soon as the foreground call ends.
                        gate.rollback()
                    }
                    stopping.get(8, TimeUnit.SECONDS)
                    failure.cause
                }
            }
        } finally {
            parent.cancel()
        }
        if (signal == Signal.TERMINATE) {
            assertInstanceOf(SQLException::class.java, error)
            assertSame(error, client.failure)
            assertSame(error, assertThrows(ConsumerFailedException::class.java) { client.close() }.cause)
        } else {
            client.close()
            assertNull(client.failure)
        }
        assertTrue(parent.children.none())
        assertEquals("0", database.query("SELECT count(*) FROM jpgmq.group_members").single())
        source.assertReleased()
        if (operation == Operation.READ || operation == Operation.OWNERSHIP) {
            val expected = if (signal == Signal.TERMINATE) "database" else "cancelled"
            val span = spans.finishedSpanItems.single { it.name == "poll telemetry" }
            assertEquals(expected, span.attributes.get(AttributeKey.stringKey("error.type")), error.toString())
        }
        if (signal != Signal.TERMINATE) {
            assertInstanceOf(CancellationException::class.java, error)
            assertInstanceOf(SQLException::class.java, error?.cause)
        }
    }

    private fun blockedBackend(blocker: Int): Int {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(4)
        while (System.nanoTime() < deadline) {
            database.query("SELECT pid FROM pg_stat_activity WHERE $blocker = ANY(pg_blocking_pids(pid))")
                .singleOrNull()?.let { return it.toInt() }
            Thread.yield()
        }
        error("Consumer never blocked on $blocker")
    }

    @Test fun `synchronous runtime pool rejection has the same known rollback classification as async`() {
        val rejected = IllegalStateException("pool unavailable")
        val unavailable = object : DataSource by source {
            override fun getConnection(): Connection = throw rejected
        }
        val failure = assertThrows(PublicationException::class.java) { Publisher(unavailable, topic).publish(PublishRecord(byteArrayOf(1))) }
        assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
        assertEquals("08001", failure.sqlState)
        assertSame(rejected, failure.cause?.cause)
        assertEquals("0", database.query("SELECT count(*) FROM jpgmq.topic_${topic.id}").single())
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `telemetry preserves uncertain and acknowledged commit cleanup outcomes`(acknowledged: Boolean) {
        val once = AtomicBoolean(true)
        val broken = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
                    val result = try { method.invoke(raw, *(args ?: emptyArray())) } catch (error: InvocationTargetException) { throw error.targetException }
                    if (method.name == (if (acknowledged) "close" else "commit") && once.compareAndSet(true, false)) throw SQLException("lost reply", "08006")
                    result
                } as Connection
            }
        }
        val failure = assertThrows(PublicationException::class.java) { Publisher(broken, topic).publish(PublishRecord(byteArrayOf(1), partition = 0)) }
        assertEquals(if (acknowledged) PublicationOutcome.COMMITTED else PublicationOutcome.UNKNOWN, failure.outcome)
        assertEquals("1", database.query("SELECT count(*) FROM jpgmq.topic_${topic.id}").single())
        val sent = metrics.collectAllMetrics().find { it.name == "messaging.client.sent.messages" }?.longSumData?.points?.sumOf { it.value } ?: 0L
        assertEquals(if (acknowledged) 1L else 0L, sent)
        assertEquals("publication_${failure.outcome.name.lowercase()}", spans.finishedSpanItems.single { it.name == "publish telemetry" }.attributes.get(AttributeKey.stringKey("error.type")))
    }

    @Test fun `broken async telemetry still resolves all accepted receipts and returns connections`() = runBlocking<Unit> {
        GlobalOpenTelemetry.resetForTest(); GlobalOpenTelemetry.set(faulty(sdk, "record"))
        AsyncPublisher(source, topic, AsyncPublisherConfig(maxBatchRecords = 4)).use { producer ->
            val receipts = List(8) { producer.submit(PublishRecord(byteArrayOf(it.toByte()), partition = 0)) }
            producer.shutdown()
            assertEquals((0L..7L).toList(), receipts.map { it.await().offset })
        }
        assertEquals("8", database.query("SELECT count(*) FROM jpgmq.topic_${topic.id}").single())
    }

    @Test fun `enabled storage maintenance instruments compaction expiration reclamation and idle backlog`() {
        val compacted = transaction { Jpgmq.createTopic(it, TopicConfig("compacted", 1, true, compactionLag = Duration.ofMillis(1), tombstoneRetention = Duration.ofMillis(1))) }
        Publisher(source, compacted).publish(listOf(PublishRecord(byteArrayOf(1), byteArrayOf(1)), PublishRecord(null, byteArrayOf(2))))
        transaction { StorageWindows.provision(it, compacted, 1); StorageWindows.activate(it, compacted, 1) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 day' WHERE state='sealed'")
        val job = Compaction.compact(source, compacted); assertNotNull(job)
        assertTrue(Retention.reclaim(source, compacted))
        val rebuilding = Consumer.bootstrap(source, compacted, GroupConfig("compacted-group", InitialOffset.EARLIEST)).also(consumers::add)
        val replay = rebuilding.poll(wait = Duration.ZERO)
        assertEquals(2, replay.records.size)
        assertTrue(replay.records.all { traceparent(it).isNotEmpty() })
        rebuilding.commit(replay); rebuilding.close()
        database.execute("UPDATE jpgmq.compacted_${compacted.id} SET appended_at=clock_timestamp()-interval '1 day' WHERE value IS NULL")
        assertEquals(1, TombstoneExpiration.expire(source, compacted, 0))
        val observed = CountDownLatch(1)
        // A span processor gives deterministic evidence of a finished automatic idle cycle.
        val processor = object : io.opentelemetry.sdk.trace.SpanProcessor {
            override fun isStartRequired() = false
            override fun isEndRequired() = true
            override fun onStart(parentContext: Context, span: io.opentelemetry.sdk.trace.ReadWriteSpan) { }
            override fun onEnd(span: io.opentelemetry.sdk.trace.ReadableSpan) { if (span.name == "maintenance") observed.countDown() }
        }
        GlobalOpenTelemetry.resetForTest()
        OpenTelemetrySdk.builder().setTracerProvider(SdkTracerProvider.builder().addSpanProcessor(processor).build()).build().use { observedSdk ->
            GlobalOpenTelemetry.set(observedSdk)
            Maintenance(source).use { assertTrue(observed.await(5, TimeUnit.SECONDS)) }
        }
        val names = spans.finishedSpanItems.map { it.name }
        assertTrue(names.containsAll(listOf("compact compacted", "reclaim compacted", "expire_tombstones compacted")))
        assertEquals(4L, counter("jpgmq.maintenance.work")) // two affected keys, one window, one tombstone.
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `caller scope cancellation settles active and queued receipts without owning SDK or leaving current spans`(queueSecond: Boolean) = runBlocking<Unit> {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val gated = object : DataSource by source {
            override fun getConnection(): Connection {
                entered.countDown()
                check(release.await(10, TimeUnit.SECONDS))
                return source.connection
            }
        }
        val parent = Job()
        val producer = AsyncPublisher(gated, topic, AsyncPublisherConfig(maxBatchRecords = 1), CoroutineScope(parent))
        try {
            val active = producer.submit(PublishRecord(byteArrayOf(1)))
            assertTrue(entered.await(5, TimeUnit.SECONDS), "Publisher did not select the batch")
            // The first batch is pinned at acquisition, so the optional second record
            // must stay queued. Linger alone cannot establish this during cancellation.
            val queued = if (queueSecond) producer.submit(PublishRecord(byteArrayOf(2))) else null
            parent.cancel()
            // Set the abort fence before letting the borrowed connection reach JDBC work.
            val stopped = async(start = CoroutineStart.UNDISPATCHED) { producer.abort() }
            release.countDown()
            stopped.await(); parent.join()
            for (receipt in listOfNotNull(active, queued)) {
                assertTrue(receipt.isCompleted)
                val failed = assertThrows(PublicationException::class.java) { runBlocking { receipt.await() } }
                assertEquals(PublicationOutcome.NOT_COMMITTED, failed.outcome)
                if (receipt === queued) assertNull(failed.sqlState)
            }
            assertEquals(1L, counter("jpgmq.operation.errors"))
            if (queueSecond) assertEquals(1L, counter("jpgmq.producer.unattempted.messages"))
            else assertTrue(metrics.collectAllMetrics().none { it.name == "jpgmq.producer.unattempted.messages" })
            val send = spans.finishedSpanItems.single { it.name == "publish telemetry" }
            assertEquals("publication_not_committed", send.attributes.get(AttributeKey.stringKey("error.type")))
            assertEquals(StatusCode.ERROR, send.status.statusCode)
            assertFalse(Span.current().spanContext.isValid)
            assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.topic_${topic.id}"))
            source.assertReleased()
            val alive = sdk.getTracer("application").spanBuilder("still alive").startSpan(); alive.end()
            assertTrue(spans.finishedSpanItems.any { it.name == "still alive" })
        } finally {
            release.countDown()
            producer.abort()
            parent.cancelAndJoin()
        }
    }

    private fun consumer() = Consumer(source, topic, GroupConfig("group", InitialOffset.EARLIEST)).also(consumers::add)
    private fun traceparent(record: ConsumerRecord) = String(record.headers.last { it.name == "jpgmq.otel.traceparent" }.value, Charsets.US_ASCII)
    private fun counter(name: String) = metrics.collectAllMetrics().single { it.name == name }.longSumData.points.sumOf { it.value }
    private fun <T> transaction(action: (Connection) -> T): T = source.connection.use {
        it.autoCommit = false
        try { action(it).also { _ -> it.commit() } } catch (error: Throwable) { it.rollback(); throw error }
    }
    private fun Telemetry.capturedIn(span: Span) = span.makeCurrent().use { captured(PublishRecord(byteArrayOf(1), partition = 0)) }
    private fun SpanContext.remote() = SpanContext.createFromRemoteParent(traceId, spanId, traceFlags, traceState)

    private fun faulty(api: OpenTelemetry, fail: String): OpenTelemetry {
        fun wrap(type: Class<*>, target: Any): Any = Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { _, method, args ->
            if (method.name == fail && fail != "end") throw IllegalStateException("injected telemetry failure")
            val value = try { method.invoke(target, *(args ?: emptyArray())) } catch (error: InvocationTargetException) { throw error.targetException }
            if (method.name == fail) throw IllegalStateException("injected telemetry cleanup failure")
            if (value != null && method.returnType.isInterface && method.returnType.packageName.startsWith("io.opentelemetry")) wrap(method.returnType, value) else value
        }
        return wrap(OpenTelemetry::class.java, api) as OpenTelemetry
    }
}
