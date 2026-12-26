package io.github.jocube.jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.context.Context
import io.opentelemetry.sdk.metrics.data.MetricDataType
import io.opentelemetry.sdk.trace.samplers.Sampler
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.io.File
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.MINUTES
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

private val spanKeys = setOf("messaging.system.name", "messaging.operation.name", "messaging.operation.type",
    "messaging.destination.name", "messaging.consumer.group.name", "messaging.batch.message_count", "error.type")
private val metricKeys = spanKeys - "messaging.batch.message_count" + "jpgmq.cleanup.operation"
private const val LAST_POLL = "jpgmq.consumer.last_poll"
private val gauges = setOf(LAST_POLL, "jpgmq.consumer.lag", "jpgmq.consumer.partitions", "jpgmq.send.buffer.messages",
    "jpgmq.send.buffer.size", "jpgmq.cleanup.overdue_topics")

internal class TelemetryTest : CompactFixture() {
    private val seen = Observed()

    @AfterEach fun allowed() {
        for (span in seen.spans.filter { it.instrumentationScopeInfo.name == "jpgmq" }) {
            assertEquals(emptySet<String>(), span.attributes.asMap().keys.mapTo(HashSet()) { it.key } - spanKeys, span.name)
            assertEquals("", span.status.description)
            assertTrue(span.events.isEmpty())
        }
        for (metric in seen.metrics().values) for (point in metric.data.points) {
            assertEquals(emptySet<String>(), point.attributes.asMap().keys.mapTo(HashSet()) { it.key } - metricKeys, metric.name)
        }
        seen.close()
    }

    private fun publisher(pool: DataSource = source, configure: PublisherConfig.Options.() -> Unit = {}) =
        Publisher(pool, PublisherConfig { automaticCleanup = false; openTelemetry = seen.api; configure() })

    private fun message(size: Int = 1, headers: List<Header> = emptyList()) =
        PublishRecord(topic, null, ByteArray(size), headers = headers, partition = 0)

    private fun stored(group: String = "reader"): List<List<String>> =
        consumer(group = group).use { c -> c.poll(ZERO).map { it.headers.text() } }

    private fun traceparents(vararg contexts: SpanContext) = contexts.map { listOf(traceparent(it)).text() }

    @Test fun `a full flow tells every span and metric with its exact names and values`() {
        val caller = seen.within("request") { caller ->
            publisher().use { p ->
                p.publish(message())
                p.publish(List(3) { message() })
                source.connection.use { c ->
                    c.autoCommit = false
                    p.publish(c, List(2) { message() })
                    c.commit()
                }
                p.send(message()).get(5, SECONDS)
            }
            caller
        }
        consumer(telemetry = seen.api, limit = 6).use { c ->
            val batch = c.poll(ZERO)
            assertEquals(6, batch.size)
            c.commit(batch)
            c.commit(batch) // Nothing left to save, so nothing to tell.
            c.poll(ZERO)
            c.commit()
            assertTrue(c.poll(ZERO).isEmpty())
            c.commit()
            assertEquals(mapOf("workers events" to 0L), seen.values("jpgmq.consumer.lag"))
            assertEquals(mapOf("workers events" to 4L), seen.values("jpgmq.consumer.partitions"))
        }
        val spans = seen.spans.filter { it.instrumentationScopeInfo.name == "jpgmq" }
        assertEquals(listOf(
            "PRODUCER publish events: events publish send jpgmq",
            "PRODUCER publish events: 3 events publish send jpgmq",
            "PRODUCER publish_in_transaction events: 2 events publish_in_transaction send jpgmq",
            "CLIENT send events: 1 events send send jpgmq",
            "CLIENT poll events: 6 workers events poll receive jpgmq",
            "CLIENT commit events: 6 workers events commit settle jpgmq",
            "CLIENT poll events: 1 workers events poll receive jpgmq",
            "CLIENT commit events: workers events commit settle jpgmq",
        ), spans.map { "${it.kind} ${it.name}: ${label(it.attributes)}" })
        assertTrue(spans.all { it.status.statusCode == StatusCode.UNSET })
        assertEquals(listOf(caller.spanId, caller.spanId, caller.spanId), spans.take(3).map { it.parentSpanId })
        assertFalse(spans[3].parentSpanContext.isValid)
        assertEquals(listOf(caller), spans[3].links.map { it.spanContext })
        fun linked(n: Int) = spans[n].links.map { it.spanContext.spanId }
        assertEquals(spans.take(3).map { it.spanId }, linked(4))
        assertEquals(listOf(caller.spanId), linked(6))

        val metrics = seen.metrics()
        val seconds = listOf(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)
        for ((name, unit) in mapOf("messaging.client.operation.duration" to "s", "jpgmq.send.buffer.duration" to "s")) {
            assertEquals(unit, metrics[name]!!.unit)
            assertEquals(MetricDataType.HISTOGRAM, metrics[name]!!.type)
            assertEquals(seconds, metrics[name]!!.histogramData.points.first().boundaries)
        }
        assertEquals(mapOf(
            "messaging.client.operation.duration" to mapOf(
                "events publish send jpgmq" to 2L,
                "events publish_in_transaction send jpgmq" to 1L,
                "events send send jpgmq" to 1L,
                "workers events poll receive jpgmq" to 3L,
                "workers events commit settle jpgmq" to 2L,
            ),
            "messaging.client.sent.messages" to mapOf("events publish jpgmq" to 4L, "events send jpgmq" to 1L),
            "messaging.client.consumed.messages" to mapOf("workers events poll jpgmq" to 7L),
            "jpgmq.send.buffer.duration" to mapOf("events" to 1L),
        ), metrics.mapValues { values(it.value) })
        for (name in listOf("messaging.client.sent.messages", "messaging.client.consumed.messages")) {
            assertEquals("{message}", metrics[name]!!.unit)
            assertTrue(metrics[name]!!.longSumData.isMonotonic)
        }
        // The metric is the length of the span.
        val poll = metrics["messaging.client.operation.duration"]!!.histogramData.points.single { "commit" in label(it.attributes) }
        assertEquals(spans.filter { it.name == "commit events" }.sumOf { it.endEpochNanos - it.startEpochNanos } / 1e9, poll.sum, 1e-6)
    }

    @Test fun `poll time leaves out the pauses and an effects block is part of its commit`() {
        val group = consumer(telemetry = seen.api)
        group.use { c ->
            assertTrue(c.poll(Duration.ofMillis(400)).isEmpty())
            publish()
            c.commit(c.poll(ZERO)) { Thread.sleep(30) }
        }
        val points = seen.metrics()["messaging.client.operation.duration"]!!.histogramData.points
        assertTrue(points.single { "poll" in label(it.attributes) }.sum < 0.4)
        assertTrue(points.single { "commit" in label(it.attributes) }.sum >= 0.03)
    }

    @Test fun `several topics are counted one by one`() {
        val other = create(TopicConfig("other", 1))
        publish(2)
        Publisher(source).use { it.publish(PublishRecord(other, null)) }
        Consumer(source, ConsumerConfig("workers") {
            automaticCleanup = false
            autoOffsetReset = AutoOffsetReset.EARLIEST
            openTelemetry = seen.api
        }).use { c ->
            c.subscribe(listOf(topic, other))
            assertEquals(3, c.poll(ZERO).size)
            assertEquals(mapOf("workers events" to 4L, "workers other" to 1L), seen.values("jpgmq.consumer.partitions"))
        }
        assertEquals(mapOf("workers events poll jpgmq" to 2L, "workers other poll jpgmq" to 1L), seen.values("messaging.client.consumed.messages"))
        assertEquals(mapOf("workers poll receive jpgmq" to 1L), seen.values("messaging.client.operation.duration"))
        assertEquals("3 workers poll receive jpgmq", label(seen.span("poll").attributes))
    }

    // Traces

    @Test fun `database work sees only its own operation or the caller of a poll`() {
        val observed = mutableListOf<String>()
        val pool = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                observed.add(Span.current().spanContext.spanId)
                return statement.executeQuery()
            }
        }
        seen.within("request") { request ->
            publisher(pool).use { p ->
                p.publish(message())
                p.send(message()).get(5, SECONDS)
            }
            assertEquals(listOf(seen.span("publish events").spanId, seen.span("send events").spanId), observed)
            observed.clear()
            consumer(pool, telemetry = seen.api, limit = 1).use { c ->
                val batch = c.poll(ZERO)
                assertTrue(observed.isNotEmpty() && observed.all { it == request.spanId })
                observed.clear()
                c.commit(batch)
                assertEquals(listOf(seen.span("commit events").spanId), observed)
                val next = c.poll(ZERO)
                observed.clear()
                c.commit(next) { observed.add(Span.current().spanContext.spanId) }
                val effects = seen.spans.last { it.name == "commit events" }
                assertTrue(observed.size >= 2 && observed.all { it == effects.spanId })
                assertEquals(request, Span.current().spanContext)
            }
        }
    }

    @Test fun `shared publish keeps each span and trace header and counts only its own records`() {
        val gate = Gate(source)
        publisher(gate) { maxInFlightPerPartition = 1 }.use { p ->
            try {
                val first = pendingPublish { p.publish(message()) }
                gate.entered.pass()
                val a = pendingPublish { current(remote(1)).use { p.publish(message()) } }
                val b = pendingPublish { current(remote(2)).use { p.publish(listOf(message(), message())) } }
                gate.proceed.countDown()
                for (receipt in listOf(first, a, b)) receipt.get(5, SECONDS)
            } finally { gate.proceed.countDown() }
        }
        assertEquals(2, gate.calls.get())
        val spans = seen.spans.filter { it.name == "publish events" }
        assertEquals(3, spans.size)
        fun context(n: Int) = spans.single { it.parentSpanId == remote(n).spanId }.spanContext
        assertEquals(traceparents(context(1), context(2), context(2)), stored().drop(1))
        assertEquals(mapOf("events publish jpgmq" to 4L), seen.values("messaging.client.sent.messages"))
        assertEquals(mapOf("events publish send jpgmq" to 3L), seen.values("messaging.client.operation.duration"))
    }

    @Test fun `each caller of a shared batch keeps its own context`() {
        val pool = Gate(source)
        publisher(pool) { maxInFlightRequests = 1; linger = ZERO }.use { p ->
            p.send(message())
            pool.entered.pass() // The next batch waits, so all of these share it.
            for (n in 1..2) Thread.ofPlatform().start { current(remote(n)).use { p.send(message()) } }.join()
            p.send(message(headers = listOf(traceparent(remote(3)))))
            pool.proceed.countDown()
        }
        assertEquals(listOf(emptyList<String>()) + traceparents(remote(1), remote(2), remote(3)), stored())
        val batch = seen.spans.last { it.name == "send events" }
        assertEquals(3, batch.attributes.asMap().entries.single { it.key.key == "messaging.batch.message_count" }.value.toString().toInt())
        assertEquals(setOf(remote(1).spanId, remote(2).spanId, remote(3).spanId), batch.links.mapTo(HashSet()) { it.spanContext.spanId })
    }

    @Test fun `a caller without a context gets none even if the sender thread carries one`() {
        val pool = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (calls.get() == 1) {
                    entered.countDown()
                    proceed.pass()
                    current(remote(9)) // Stays on this thread, as an agent may leave it.
                }
                carried = Context.current() != Context.root()
                return statement.executeQuery()
            }
            val entered = java.util.concurrent.CountDownLatch(1)
            val proceed = java.util.concurrent.CountDownLatch(1)
            var carried = false
        }
        publisher(pool) { maxInFlightRequests = 1; linger = ZERO }.use { p ->
            p.send(message())
            pool.entered.pass()
            p.send(message())
            pool.proceed.countDown()
        }
        assertEquals(2, pool.calls.get())
        assertTrue(pool.carried)
        assertEquals(List(2) { emptyList<String>() }, stored())
        val span = seen.spans.last { it.name == "send events" }
        assertFalse(span.parentSpanContext.isValid)
        assertTrue(span.links.isEmpty())
    }

    @Test fun `an unsampled context leaves no trace and own headers are never replaced`() {
        val own = listOf(Header("a", byteArrayOf(-1)), traceparent(remote(5)))
        val given = message(headers = own)
        publisher().use { p ->
            current(remote(1, sampled = false)).use {
                p.publish(message())
                p.send(message()).get(5, SECONDS)
            }
            current(remote(2)).use {
                p.publish(given)
                p.send(given).get(5, SECONDS)
                p.publish(listOf(given, message(headers = own.take(1))))
            }
        }
        assertSame(own, own.also { assertEquals(2, given.headers.size) })
        val span = seen.spans.last { it.name == "publish events" }
        val before = own.text()
        assertEquals(listOf(emptyList(), emptyList(), before, before, before,
            own.take(1).text() + listOf(traceparent(span.spanContext)).text()), stored())
        assertEquals(listOf(SpanKind.CLIENT, SpanKind.PRODUCER), seen.spans.filter { it.name == "publish events" }.map { it.kind })
        assertEquals(listOf(remote(5).spanId), span.links.map { it.spanContext.spanId })
    }

    @Test fun `processing continues the trace of a record as the guide shows`() {
        val caller = seen.within("request") { caller ->
            publisher().use { it.send(message()).get(5, SECONDS) }
            caller
        }
        val instance: OpenTelemetry = seen.api
        val tracer = instance.getTracer("application")
        consumer().use { c ->
            for (record in c.poll(ZERO)) {
                val origin = instance.propagators.textMapPropagator.extract(Context.root(), record.headers, HeaderGetter)
                val span = tracer.spanBuilder("process ${record.topic.config.name}")
                    .setSpanKind(SpanKind.CONSUMER).setParent(origin).startSpan()
                try {
                    span.makeCurrent().use { assertEquals(span, Span.current()) }
                } finally {
                    span.end()
                }
            }
        }
        val process = seen.span("process events")
        assertEquals(caller.traceId to caller.spanId, process.traceId to process.parentSpanId)
    }

    @Test fun `trace headers can be turned off and links remain`() {
        publisher { traceHeaders = false }.use { p ->
            current(remote(1)).use {
                p.publish(message())
                p.send(message()).get(5, SECONDS)
            }
        }
        assertEquals(List(2) { emptyList<String>() }, stored())
        assertEquals(SpanKind.CLIENT, seen.span("publish events").kind)
        assertEquals(listOf(remote(1).spanId), seen.span("send events").links.map { it.spanContext.spanId })
    }

    @Test fun `300 messages of one publish share a link and never share header bytes`() {
        publisher().use { it.publish(List(300) { message() }) }
        val batch = consumer(telemetry = seen.api).use { it.poll(ZERO) }
        assertEquals(300, batch.size)
        val origin = seen.span("publish events").spanContext
        assertEquals(origin.spanId, seen.span("poll events").links.single().spanContext.spanId)
        for (record in batch) {
            assertEquals(traceparents(origin).single(), record.headers.text())
            record.headers.single().value.fill(0)
            assertEquals(0.toByte(), record.headers.single().value.first())
        }
    }

    @Test fun `a poll links at most 128 origins`() {
        Publisher(source).use { p -> p.publish(List(300) { message(headers = listOf(traceparent(remote(it + 1)))) }) }
        consumer(telemetry = seen.api).use { assertEquals(300, it.poll(ZERO).size) }
        val links = seen.span("poll events").links.map { it.spanContext.spanId }
        assertEquals((1..128).map { remote(it).spanId }, links)
    }

    // Limits

    private val cost = Message(PublishRecord(Topic(1, TopicConfig("t", 1), 1), null, null, headers = listOf(traceparent(remote(1))))).bytes

    @Test fun `a message at its size limit goes without the header`() {
        topic = create(TopicConfig("small", 1) { maxMessageBytes = 200 })
        val sizes = listOf(200, 200 - cost + 1, 200 - cost)
        publisher().use { p ->
            current(remote(1)).use {
                for (size in sizes) {
                    p.publish(message(size))
                    p.send(message(size)).get(5, SECONDS)
                }
                for (send in listOf(false, true)) {
                    val large = assertThrows(PublicationException::class.java) { if (send) p.send(message(201)) else p.publish(message(201)) }
                    assertEquals(WriteOutcome.NOT_COMMITTED, large.outcome)
                }
            }
        }
        assertEquals(listOf(0, 0, 0, 0, 1, 1), stored().map { it.size })
    }

    @Test fun `a call at its size limit fills up with headers and no more`() {
        topic = create(TopicConfig("large", 1) { maxMessageBytes = 4 * MIB; compression = Compression.OFF })
        val sizes = listOf(3 * MIB, 3 * MIB, 3 * MIB, 3 * MIB, 4 * MIB - cost - 1)
        publisher().use { p -> p.publish(sizes.map { message(it) }) }
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_large WHERE headers::text LIKE '%traceparent%'"))
    }

    @Test fun `what the buffer reserves is what is stored`() {
        for ((left, traced) in listOf(0 to false, cost - 1 to false, cost to true)) {
            val pool = Gate(source)
            val group = "left-$left"
            val before = stored(group).size
            publisher(pool) {
                bufferMemory = 2 * (100L + 64) + left
                maxBlock = ZERO
                maxInFlightRequests = 1
                linger = ZERO
            }.use { p ->
                p.send(message(100))
                pool.entered.pass()
                current(remote(1)).use { p.send(message(100)) } // Only just fits, and never waits.
                assertEquals(mapOf("events" to 2L), seen.values("jpgmq.send.buffer.messages"))
                val reserved = seen.values("jpgmq.send.buffer.size").getValue("events")
                val full = assertThrows(PublicationException::class.java) { p.send(message(100)) }
                assertInstanceOf(TimeoutException::class.java, full.cause)
                pool.proceed.countDown()
                p.flush(Duration.ofSeconds(5))
                eventually { seen.values("jpgmq.send.buffer.size") == mapOf("events" to 0L) }
                val bytes = scalar("""SELECT sum(octet_length(value_bytes)+coalesce(octet_length(headers::text),0)+64) FROM
                    (SELECT * FROM jpgmq.messages_events WHERE partition=0 AND "offset">=$before) m""")
                assertEquals(bytes.toLong(), reserved)
            }
            assertEquals(traced, stored("$group-after").last().isNotEmpty())
        }
        assertEquals(3L, seen.values("messaging.client.operation.duration")["buffer_full events send send jpgmq"])
    }

    // Results

    @Test fun `only what is known to be stored counts as sent`() {
        fun fails(p: Publisher, outcome: WriteOutcome) {
            assertEquals(outcome, assertThrows(PublicationException::class.java) { p.publish(message()) }.outcome)
            val sent = assertThrows(ExecutionException::class.java) { p.send(message()).get(5, SECONDS) }
            assertEquals(outcome, (sent.cause as PublicationException).outcome)
        }
        publisher(object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                statement.executeQuery().close()
                throw SQLException("reply lost", "08006")
            }
        }).use { fails(it, WriteOutcome.UNKNOWN) }
        publisher(object : DataSource by source {
            override fun getConnection(): Connection = throw SQLException("offline")
        }).use { fails(it, WriteOutcome.NOT_COMMITTED) }
        assertTrue(seen.values("messaging.client.sent.messages").isEmpty())
        assertTrue(seen.spans.all { it.status.statusCode == StatusCode.ERROR })
        publisher(object : Intercept(source) {
            override fun release(connection: Connection) {
                connection.close()
                throw SQLException("return failed")
            }
        }).use { p ->
            p.publish(message())
            p.send(message()).get(5, SECONDS)
        }
        assertEquals(mapOf("events publish jpgmq" to 1L, "events send jpgmq" to 1L), seen.values("messaging.client.sent.messages"))
        val errors = seen.values("messaging.client.operation.duration").filterKeys { "committed" in it || "unknown" in it }
        assertEquals(setOf("unknown", "not_committed").flatMapTo(HashSet()) { e -> listOf("publish", "send").map { "$e events $it send jpgmq" } }, errors.keys)
        assertTrue(errors.values.all { it == 1L })
    }

    @Test fun `an interrupted caller leaves the result to the late reply`() {
        val pool = Gate(source)
        publisher(pool).use { p ->
            val call = FutureTask { runCatching { p.publish(message()) } }
            val thread = Thread.startVirtualThread(call)
            try {
                pool.entered.pass()
                thread.interrupt()
                val stopped = call.get(5, SECONDS).exceptionOrNull() as PublishInterruptedException
                assertTrue(seen.values("messaging.client.operation.duration").isEmpty())
                pool.proceed.countDown()
                stopped.pending!!.get(5, SECONDS)
                eventually { seen.spans.isNotEmpty() && seen.values("messaging.client.sent.messages").isNotEmpty() }
            } finally { pool.proceed.countDown() }
        }
        assertEquals(mapOf("events publish jpgmq" to 1L), seen.values("messaging.client.sent.messages"))
        assertEquals(StatusCode.UNSET, seen.span("publish events").status.statusCode)
    }

    @Test fun `failed polls and commits carry a type and nothing else`() {
        publish(2)
        val pool = LostReplies(source)
        consumer(pool, telemetry = seen.api).use { c ->
            val batch = c.poll(ZERO)
            assertThrows(IllegalStateException::class.java) { c.commit(batch) { error("secret") } }
            c.wakeup()
            assertThrows(WakeupException::class.java) { c.poll(ZERO) }
            db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
            c.seek(TopicPartition(topic, 0), 0)
            assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
        }
        assertEquals(mapOf(
            "workers events poll receive jpgmq" to 1L,
            "_OTHER workers events commit settle jpgmq" to 1L,
            "messages_expired workers events poll receive jpgmq" to 1L,
        ), seen.values("messaging.client.operation.duration"))
        val failed = seen.span("commit events")
        assertEquals(StatusCode.ERROR, failed.status.statusCode)
        assertEquals("_OTHER 2 workers events commit settle jpgmq", label(failed.attributes))
    }

    // A provider that fails

    /** Everything an application can see of one round, relative to the offsets before. */
    private fun round(pool: DataSource, api: OpenTelemetry, collect: () -> Unit): List<Any?> {
        val results = ArrayList<Any?>()
        current(remote(1)).use {
            Publisher(pool, PublisherConfig { automaticCleanup = false; openTelemetry = api }).use { p ->
                val first = p.publish(message()).offset
                results.add(p.publish(List(2) { message(headers = listOf(traceparent(remote(it + 1)))) }).map { it.offset - first })
                results.add(pool.connection.use { c ->
                    c.autoCommit = false
                    p.publish(c, listOf(message())).map { it.offset - first }.also { c.commit() }
                })
                results.add(p.send(message()).get(5, SECONDS).offset - first)
                val large = assertThrows(PublicationException::class.java) { p.send(message(2 * MIB)) }
                results.add(large.outcome)
                collect()
            }
        }
        consumer(pool, telemetry = api, limit = 3).use { c ->
            val batch = c.poll(ZERO)
            results.add(batch.size)
            results.add(batch.last().offset - batch.first().offset)
            c.commit(batch)
            results.add(runCatching { c.commit(c.poll(ZERO)) { error("effect") } }.exceptionOrNull()?.message)
            val again = c.poll(ZERO)
            results.add(again.size)
            c.commit(again) {}
            results.add(c.poll(ZERO).size)
            collect()
        }
        results.add(scalar("SELECT distance FROM jpgmq.consumer_lag WHERE partition=0"))
        val telemetry = Telemetry.open(api)
        fun cleanup(pass: () -> CleanupPass) = CleanupSchedule(pass = { _, _, _, _, _, _ -> pass() }, warn = {})
            .run(pool, MaintenanceConfig(), telemetry)
        results.add(cleanup { CleanupPass(7, null, null, 3.0, false, true, 1, "fold 5 events") })
        results.add(cleanup { throw SQLException("offline") })
        collect()
        telemetry?.close()
        return results
    }

    @Test fun `a provider that throws at any call changes no result`() = oneSlot(source) { maximumPoolSize = 4 }.use { pool ->
        val calls = AtomicInteger()
        val known = ConcurrentHashMap.newKeySet<String>()
        val failed = ConcurrentHashMap.newKeySet<String>()
        val expected = round(pool, failing(seen.api) { calls.incrementAndGet(); known += it }) { seen.metrics() }
        assertEquals(listOf<Any?>(listOf(1L, 2L), listOf(3L), 4L, WriteOutcome.NOT_COMMITTED, 3, 2L, "effect", 2, 0, "0", 3_000_000L,
            Duration.ofSeconds(5).toNanos()), expected)
        val total = calls.get()
        for (n in 1..total) {
            calls.set(0)
            val api = failing(seen.api) {
                if (calls.incrementAndGet() == n) {
                    failed += it
                    throw if (n % 2 == 0) IllegalStateException(it) else NoSuchMethodError(it)
                }
            }
            assertEquals(expected, round(pool, api) { seen.metrics() }, "call $n")
        }
        assertEquals(known, failed)
        println("Provider calls failed one by one: $total, methods ${failed.size}")
        assertEquals(expected, round(pool, failing(seen.api) { error(it) }) { seen.metrics() })
        assertTrue(failed.containsAll(listOf("Span.end", "SpanBuilder.startSpan", "TextMapPropagator.inject",
            "TextMapPropagator.extract", "DoubleHistogram.record", "LongCounter.add", "Meter.batchCallback",
            "ObservableLongMeasurement.record", "BatchCallback.close")), failed.toString())
    }

    @Test fun `an error of the JVM passes but a receipt still learns it`() {
        var fatal = false
        val api = failing(seen.api) { if (fatal && it == "SpanBuilder.startSpan") throw OutOfMemoryError("test") }
        Publisher(source, PublisherConfig { automaticCleanup = false; openTelemetry = api }).use { p ->
            fatal = true
            assertThrows(OutOfMemoryError::class.java) { p.publish(message()) }
            val lost = assertThrows(ExecutionException::class.java) { p.send(message()).get(5, SECONDS) }
            assertInstanceOf(OutOfMemoryError::class.java, lost.cause!!.cause)
            fatal = false
            assertEquals(0L, p.send(message()).get(5, SECONDS).offset)
        }
    }

    // Gauges

    private fun gauges() = seen.metrics().keys.filterTo(HashSet()) { it in gauges }

    @Test fun `a stalled poll loses its partitions but remains the oldest until close`() {
        var now = 0L
        val config = ConsumerConfig("workers") { maxPollInterval = Duration.ofSeconds(2) }
        fun age() = seen.metrics().getValue(LAST_POLL).doubleGaugeData.points.single().value
        fun handle() = checkNotNull(Telemetry.open(seen.api, config.groupId)).also {
            it.subscribed(listOf(topic), config.maxPollInterval.toNanos()) { now }
        }
        val positions = (0..3).associate { TopicPartition(topic, it) to Cursor(1, 0, head = 2) }
        val stalled = handle()
        val active = handle()
        assertTrue(gauges().isEmpty())
        stalled.polling()
        stalled.positions(positions)
        now = 1_999_999_999
        assertEquals(1.999999999, age())
        assertEquals(4L, seen.values("jpgmq.consumer.partitions").values.single())
        assertEquals(8L, seen.values("jpgmq.consumer.lag").values.single())
        now++
        assertEquals(setOf(LAST_POLL), gauges())
        active.polling()
        active.positions(positions)
        now += 250_000_000
        assertEquals(2.25, age())
        assertEquals(4L, seen.values("jpgmq.consumer.partitions").values.single())
        assertEquals(8L, seen.values("jpgmq.consumer.lag").values.single())
        stalled.close()
        assertEquals(0.25, age())
        active.close()
        assertTrue(gauges().isEmpty())
    }

    @Test fun `a blocked fetch ages without another handoff`() {
        var now = 0L
        val gate = FetchGate(source)
        gate.armed = false
        val config = ConsumerConfig("workers")
        checkNotNull(Telemetry.open(seen.api, config.groupId)).use { telemetry ->
            val state = Consumption(gate, config, listOf(topic), telemetry = telemetry) { now }
            state.fetch()
            state.snapshot()
            gate.armed = true
            now = 1_000_000_000
            val task = FutureTask { state.fetch() }
            Thread.startVirtualThread(task)
            try {
                gate.entered.pass()
                assertEquals(0.0, seen.metrics().getValue(LAST_POLL).doubleGaugeData.points.single().value)
                assertEquals(4L, seen.values("jpgmq.consumer.partitions").values.single())
                now += config.maxPollInterval.toNanos() + 1
                assertEquals(setOf(LAST_POLL), gauges())
            } finally {
                gate.proceed.countDown()
                task.get(5, SECONDS)
                state.leave()
            }
        }
    }

    @Test fun `consumers of one process are added up and leave one by one`() {
        publish(5)
        val first = consumer(telemetry = seen.api, limit = 2)
        assertEquals(2, first.poll(ZERO).size)
        assertEquals(mapOf("workers events" to 3L), seen.values("jpgmq.consumer.lag"))
        val other = consumer(group = "others", telemetry = seen.api, limit = 1)
        other.poll(ZERO)
        assertEquals(mapOf("workers events" to 3L, "others events" to 4L), seen.values("jpgmq.consumer.lag"))
        val second = consumer(telemetry = seen.api)
        second.poll(ZERO)
        first.poll(ZERO)
        first.commit()
        first.poll(ZERO)
        second.poll(ZERO)
        assertEquals(4L, seen.values("jpgmq.consumer.partitions")["workers events"])
        first.close()
        assertEquals(2L, seen.values("jpgmq.consumer.partitions")["workers events"])
        second.close()
        assertEquals(mapOf("others events" to 4L), seen.values("jpgmq.consumer.lag"))
        other.close()
        assertEquals(emptySet<String>(), gauges())
    }

    @Test fun `gauges answer while the database blocks and end with a close that timed out`() {
        publish(3)
        val pool = FetchGate(source)
        val c = consumer(pool, telemetry = seen.api)
        pool.armed = false
        assertEquals(3, c.poll(ZERO).size)
        pool.armed = true
        val poll = FutureTask { runCatching { c.poll(Duration.ofSeconds(10)) } }
        Thread.startVirtualThread(poll)
        val gate = Gate(source)
        val p = publisher(gate) { linger = ZERO }
        try {
            pool.entered.pass()
            p.send(message(10))
            gate.entered.pass()
            val read = FutureTask { listOf("jpgmq.send.buffer.size", "jpgmq.consumer.partitions", "jpgmq.consumer.lag").map(seen::values) }
            Thread.startVirtualThread(read)
            assertEquals(listOf(mapOf("events" to 74L), mapOf("workers events" to 4L), mapOf("workers events" to 0L)), read.get(3, SECONDS))
            assertThrows(TimeoutException::class.java) { p.close(ZERO) }
            assertEquals(setOf(LAST_POLL, "jpgmq.consumer.partitions", "jpgmq.consumer.lag"), gauges())
            c.wakeup()
            poll.get(5, SECONDS)
            assertThrows(TimeoutException::class.java) { c.close(ZERO) }
            assertEquals(emptySet<String>(), gauges())
        } finally {
            pool.proceed.countDown()
            gate.proceed.countDown()
            p.close()
            c.close()
        }
        assertEquals(emptySet<String>(), gauges())
    }

    // Cleanup

    private fun step(telemetry: Telemetry) =
        cleanupPass(source, 0, Duration.ofSeconds(5), 1000).also { telemetry.cleaned(it, 1_000_000) }.done

    @Test fun `cleanup tells its steps apart`() {
        val telemetry = Telemetry.open(seen.api)!!
        assertNull(step(telemetry))
        publish(5)
        due()
        assertEquals("turn 0 events", step(telemetry))
        assertEquals(listOf("move 0 events", "move 0 events"), List(2) { step(telemetry) })
        source.connection.use { reader ->
            reader.autoCommit = false
            reader.createStatement().use { it.execute("SELECT FROM jpgmq.log_${topic.id}") }
            expire(0)
            assertEquals("empty blocked events", step(telemetry))
            reader.rollback()
        }
        db.execute("UPDATE jpgmq.topics SET next_run='-infinity'")
        assertEquals("empty 5 events", step(telemetry))
        publish(2)
        rotate()
        expire(1)
        assertEquals("empty 2 events", step(telemetry))
        db.execute("UPDATE jpgmq.topics SET next_run='infinity'")

        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        put(item("a"), item("b"), item("b", null), item("c"))
        rotate()
        assertEquals("fold 4 state", step(telemetry))
        fun next(prepare: String): String {
            db.execute(prepare)
            wake()
            return generateSequence { step(telemetry) }.toList().single { !it.startsWith("check") }
        }
        assertEquals("empty 4 state", next("SELECT 1"))
        assertEquals("expire_markers 1 state", next("""
            UPDATE jpgmq.floors SET marker_seen_at=now()-interval '2 days';
            UPDATE $latest SET compacted_at=now()-interval '2 days'"""))
        assertEquals("expire_age 2 state", next("UPDATE $latest SET appended_at=now()-interval '9 days'"))
        telemetry.cleanupFailed(SQLException("secret", "57014"), 1)
        telemetry.close()
        assertEquals(mapOf(
            "empty events" to 7L, "fold state" to 4L, "empty state" to 4L, "expire_markers state" to 1L, "expire_age state" to 2L,
        ), seen.values("jpgmq.cleanup.messages"))
        val steps = seen.values("jpgmq.cleanup.duration")
        assertEquals(4L, steps["look"])
        assertEquals(1L, steps["turn events"])
        assertEquals(1L, steps["blocked empty events"])
        assertEquals(1L, steps["timeout attempt"])
        assertTrue(steps.keys.any { it == "check state" })
        assertEquals("s", seen.metrics()["jpgmq.cleanup.duration"]!!.unit)
    }

    @Test fun `a failed step and a missing right have their own type`() {
        val telemetry = Telemetry.open(seen.api)!!
        state()
        put(item("a"), item("b"))
        rotate()
        db.execute("ALTER TABLE $latest ADD CONSTRAINT refuse CHECK (key<>'b')")
        assertEquals("fold 0 state", step(telemetry))
        telemetry.cleaned(CleanupPass(null, null, null, 0.0, true, false, 1), 1)
        telemetry.close()
        assertEquals(mapOf("database fold state" to 1L, "permission_denied look" to 1L), seen.values("jpgmq.cleanup.duration"))
        assertTrue(seen.values("jpgmq.cleanup.messages").isEmpty())
    }

    @Test fun `a report says how many topics are overdue for five minutes`() {
        publish()
        due()
        db.execute("UPDATE jpgmq.heads SET first_append=now()-interval '29 days' WHERE first_append IS NOT NULL")
        db.execute("UPDATE jpgmq.cleanup_clock SET looked_at='-infinity',reported_at='-infinity'")
        val telemetry = Telemetry.open(seen.api)!!
        val warnings = ArrayList<String>()
        CleanupSchedule(warn = warnings::add, pass = { _, _, _, _, _, _ -> CleanupPass(null, null, null, 0.0, false, true, 1) })
            .run(source, null, telemetry)
        assertEquals(1, warnings.size)
        assertEquals(mapOf("" to 1L), seen.values("jpgmq.cleanup.overdue_topics"))
        assertEquals(mapOf("look" to 1L, "report" to 1L), seen.values("jpgmq.cleanup.duration"))
        telemetry.reported(1, null, 0, System.nanoTime() - MINUTES.toNanos(5))
        assertTrue(seen.values("jpgmq.cleanup.overdue_topics").isEmpty())
        telemetry.close()
    }

    @Test fun `the shared cleaner tells the Maintenance in charge or the oldest handle with an instance`() {
        Observed().use { second ->
            val pool = Intercept(source)
            fun maintenance(api: OpenTelemetry?) = Maintenance(pool, MaintenanceConfig { openTelemetry = api; interval = Duration.ofMillis(5) })
            val handles = listOf(null, seen.api, second.api).map { Publisher(pool, PublisherConfig { openTelemetry = it }) }
            try {
                maintenance(null).use { eventually { seen.metrics().containsKey("jpgmq.cleanup.duration") } }
                assertNull(second.metrics()["jpgmq.cleanup.duration"])
                maintenance(second.api).use { eventually { second.metrics().containsKey("jpgmq.cleanup.duration") } }
            } finally { handles.forEach { it.close() } }
        }
    }
}

internal class MonitoringQueryTest : StorageFixture() {
    @Test fun `the queries of the guide tell a lost message an absent reader and late cleanup`() {
        val queries = File("docs/observability.md").readText().substringAfter("```sql\n").substringBefore("```").split(";").map { it.trim() }.filter { it.isNotEmpty() }
        assertEquals(3, queries.size)
        publish(5)
        consumer(limit = 1).use { it.commit(it.poll(ZERO)) }
        rotate()
        expire(0)
        assertEquals(topic.id, maintain(source))
        publish(2)
        fun row(sql: String) = scalar("SELECT to_jsonb(q) FROM ($sql) q")
        assertEquals("""{"topic": "events", "unread": 4, "distance": 6, "group_id": "workers", "lost_messages": 1}""", row(queries[0]))
        assertTrue(""""failing": false""" in row(queries[1]))
        assertEquals("""{"head": 7, "topic": "events", "messages": 2}""", row(queries[2]))
        due()
        db.execute("UPDATE jpgmq.heads SET first_append=now()-interval '29 days' WHERE first_append IS NOT NULL")
        assertTrue(scalar("SELECT overdue_seconds>300 FROM (${queries[1]}) q") == "t")
    }
}

internal class GlobalTelemetryTest : StorageFixture() {
    @AfterEach fun forget() = GlobalOpenTelemetry.resetForTest()

    @Test fun `the library uses a global instance but never sets one`() {
        GlobalOpenTelemetry.resetForTest()
        publish()
        consumer().use { it.commit(it.poll(ZERO)) }
        Maintenance(source).close()
        assertNull(Telemetry.open(null))
        assertFalse(GlobalOpenTelemetry.isSet())
        Observed(Sampler.alwaysOff()).use { seen ->
            GlobalOpenTelemetry.set(seen.api) // Throws if there was one.
            publish()
            assertEquals(mapOf("events publish jpgmq" to 1L), seen.values("messaging.client.sent.messages"))
            assertTrue(seen.spans.isEmpty())
        }
    }
}

/** The same trips, with everything sampled. */
internal open class TelemetryTripTest : TripTest() {
    override val telemetryOverhead = true
    private val seen = Observed()

    @BeforeEach fun observe() {
        GlobalOpenTelemetry.resetForTest()
        GlobalOpenTelemetry.set(seen.api)
    }

    @AfterEach fun told() {
        GlobalOpenTelemetry.resetForTest()
        val calls = seen.values("messaging.client.operation.duration").keys.map { it.substringAfter("events ").substringBefore(' ') }
        assertEquals(setOf("publish", "publish_in_transaction", "send", "poll", "commit"), calls.toSet())
        seen.close()
    }
}

internal class CompactTelemetryTripTest : TelemetryTripTest() {
    override val policy = CleanupPolicy.COMPACT
}
