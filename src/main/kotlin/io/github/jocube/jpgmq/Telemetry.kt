package io.github.jocube.jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.metrics.LongHistogram
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.Context
import io.opentelemetry.context.Scope
import io.opentelemetry.context.propagation.TextMapGetter
import java.nio.charset.StandardCharsets
import java.sql.SQLException
import java.util.concurrent.CancellationException
import java.util.concurrent.atomic.AtomicBoolean

// The application owns providers/exporters. No callbacks, SDK, threads, or SQL here.
internal object Telemetry {
    // SDK defaults are not unit-aware: a seconds histogram otherwise starts at five seconds.
    private val durationBuckets = listOf(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)
    private val warned = AtomicBoolean()
    @Volatile private var cached: Instruments? = null
    val enabled: Boolean get() = safe { GlobalOpenTelemetry.getOrNoop() !== OpenTelemetry.noop() } ?: false

    private fun instruments(): Instruments? = safe {
        val api = GlobalOpenTelemetry.getOrNoop()
        if (api === OpenTelemetry.noop()) return@safe null
        cached?.takeIf { it.api === api } ?: synchronized(this) {
            cached?.takeIf { it.api === api } ?: Instruments(api).also { cached = it }
        }
    }

    fun <T> measure(name: String, topic: Topic? = null, group: String? = null, kind: SpanKind = SpanKind.INTERNAL, root: Boolean = false,
                    action: (Observation?) -> T): T {
        val instruments = instruments()
        val observation = safe { instruments?.start(name, topic, group, kind, root) }
        var error: Throwable? = null
        try { return action(observation) }
        catch (failure: Throwable) { error = failure; throw failure }
        finally { safe { observation?.finish(error) } }
    }

    fun captured(record: PublishRecord): PublishRecord = safe {
        propagate(record, Context.current())
    } ?: record

    // Root async batches inject only traceparent: fixed size can be reserved at admission.
    // This keeps byte backpressure exact without starting a span per queued record.
    fun rootBytes(record: PublishRecord): Long = safe {
        if (traceContext(record.headers).isValid) 0L else 8L + "jpgmq.otel.traceparent".length + 55
    } ?: 0L

    fun propagate(record: PublishRecord, context: Context, traceState: Boolean = true): PublishRecord {
        if (!Span.fromContext(context).spanContext.isValid || traceContext(record.headers).isValid) return record
        return safe {
            val added = ArrayList<Header>(2)
            W3CTraceContextPropagator.getInstance().inject(context, added) { headers, name, value ->
                if (traceState || name == "traceparent") headers?.add(Header("jpgmq.otel.$name", value.toByteArray(StandardCharsets.US_ASCII)))
            }
            if (added.isEmpty()) record else record.copy(headers = record.headers + added)
        } ?: record
    }

    fun buffered(records: Int, bytes: Long, oldestNanos: Long) { safe {
        instruments()?.let { metrics ->
            metrics.bufferRecords.record(records.toLong())
            metrics.bufferBytes.record(bytes)
            metrics.queueDuration.record((System.nanoTime() - oldestNanos) / 1e9)
        }
    } }

    fun backlog(topics: Int) { safe { instruments()?.pendingTopics?.record(topics.toLong()) } }
    fun assignments(partitions: Int, changed: Int) { safe {
        instruments()?.let { metrics ->
            metrics.assigned.record(partitions.toLong())
            metrics.transfers.add(changed.toLong())
        }
    } }
    fun unattempted(records: Int) { safe { instruments()?.unattempted?.add(records.toLong()) } }
    fun maintenanceFailure(error: Throwable) { safe {
        instruments()?.maintenanceErrors?.add(1, Attributes.builder().put("error.type", errorType(error)).build())
    } }

    private val getter = object : TextMapGetter<List<Header>> {
        override fun get(carrier: List<Header>?, key: String): String? {
            val value = carrier?.lastOrNull { it.name == "jpgmq.otel.$key" }?.value ?: return null
            if (value.size > 512 || value.any { it < 0 || it > 127 }) return null
            return String(value, StandardCharsets.US_ASCII)
        }
    }

    private fun traceContext(headers: List<Header>) = Span.fromContext(
        W3CTraceContextPropagator.getInstance().extract(Context.root(), headers, getter),
    ).spanContext

    private fun errorType(error: Throwable): String = when (error) {
        is PublicationException -> "publication_${error.outcome.name.lowercase()}"
        is ConsumerCommitException -> "commit_${error.outcome.name.lowercase()}"
        is OwnershipLostException, is StaleOwnershipException, is MaintenanceOwnershipLost -> "ownership_lost"
        is RetentionGapException -> "retention_gap"
        is DeletionHistoryGapException -> "deletion_history_gap"
        is BootstrapExpiredException -> "bootstrap_expired"
        is CancellationException, is InterruptedException -> "cancelled"
        is SQLException -> "database"
        is IllegalArgumentException, is IllegalStateException, is ArithmeticException -> "invalid_operation"
        else -> "internal"
    }

    private inline fun <T> safe(action: () -> T): T? = try { action() } catch (error: Exception) {
        if (warned.compareAndSet(false, true)) {
            try { org.slf4j.LoggerFactory.getLogger(Telemetry::class.java).warn("OpenTelemetry failed; messaging continues.", error) }
            catch (_: Exception) { }
        }
        null
    }

    internal class Observation private constructor(
        private val metrics: Instruments,
        private val name: String,
        val span: Span,
        private val scope: Scope?,
    ) {
        private val started = System.nanoTime()
        private var links: MutableSet<SpanContext>? = null
        var records: Int = 0
        var bytes: Long = 0
        var work: Long = 0

        fun propagate(record: PublishRecord, traceState: Boolean): PublishRecord = safe {
            Telemetry.propagate(record, Context.current().with(span), traceState)
        } ?: record

        fun link(headers: List<Header>) { safe {
            if (span.isRecording && (links?.size ?: 0) < 128) {
                val origin = traceContext(headers)
                val own = span.spanContext
                if (origin.isValid && (origin.traceId != own.traceId || origin.spanId != own.spanId)) {
                    val seen = links ?: HashSet<SpanContext>().also { links = it }
                    if (seen.add(origin)) span.addLink(origin)
                }
            }
        } }

        fun received(delivered: List<ConsumerRecord>, encodedBytes: Long) {
            records = delivered.size
            bytes = encodedBytes
            if (safe { span.isRecording } == true) delivered.forEach { link(it.headers) }
        }

        fun finish(error: Throwable?) {
            // End/restore context even if a user provider throws while recording a metric.
            try { safe {
                val attributes = Attributes.builder().put("messaging.system.name", "jpgmq")
                    .put("messaging.operation.name", name).put("messaging.operation.type", operationType(name))
                if (error != null) {
                    val type = errorType(error)
                    attributes.put("error.type", type)
                    safe { span.setStatus(StatusCode.ERROR); span.setAttribute("error.type", type) }
                }
                val attrs = attributes.build()
                safe { span.setAttribute("messaging.batch.message_count", records.toLong()) }
                val duration = if (name == "publish" || name == "poll" || name == "commit") metrics.duration else metrics.activityDuration
                duration.record((System.nanoTime() - started) / 1e9, attrs)
                if (name == "publish" || name == "poll" || name == "commit") metrics.batches.record(records.toLong(), attrs)
                if (name == "publish" || name == "poll" || name == "compact") metrics.bytes.record(bytes, attrs)
                if (error != null) metrics.errors.add(1, attrs)
                val committed = error == null || error is PublicationException && error.outcome == PublicationOutcome.COMMITTED
                if (name == "publish" && committed) metrics.sent.add(records.toLong(), attrs)
                if (name == "poll" && error == null) metrics.consumed.add(records.toLong(), attrs)
                if (work != 0L) metrics.work.add(work, attrs)
            } } finally {
                try { safe { scope?.close() } } finally { safe { span.end() } }
            }
        }

        companion object {
            fun start(metrics: Instruments, name: String, topic: Topic?, group: String?, kind: SpanKind, root: Boolean): Observation {
                val builder = metrics.tracer.spanBuilder("$name${topic?.let { " ${it.config.name}" } ?: ""}")
                    .setSpanKind(kind).setAttribute("messaging.system.name", "jpgmq")
                    .setAttribute("messaging.operation.name", name).setAttribute("messaging.operation.type", operationType(name))
                if (root) builder.setNoParent()
                if (topic != null) builder.setAttribute("messaging.destination.name", topic.config.name)
                if (group != null) builder.setAttribute("messaging.consumer.group.name", group)
                val span = builder.startSpan()
                val scope = safe { span.makeCurrent() }
                return Observation(metrics, name, span, scope)
            }
        }
    }

    private fun operationType(name: String): String = when (name) {
        "publish" -> "send"
        "poll" -> "receive"
        "commit" -> "settle"
        else -> name
    }

    internal class Instruments(val api: OpenTelemetry) {
        val tracer = api.getTracer("jpgmq", "0.1.0")
        private val meter = api.getMeter("jpgmq")
        val duration: DoubleHistogram = seconds("messaging.client.operation.duration")
        val activityDuration: DoubleHistogram = seconds("jpgmq.operation.duration")
        val batches: LongHistogram = meter.histogramBuilder("jpgmq.batch.records").ofLongs().setUnit("{record}").build()
        val bytes: LongHistogram = meter.histogramBuilder("jpgmq.batch.bytes").ofLongs().setUnit("By").build()
        val errors: LongCounter = meter.counterBuilder("jpgmq.operation.errors").build()
        val sent: LongCounter = meter.counterBuilder("messaging.client.sent.messages").setUnit("{message}").build()
        val consumed: LongCounter = meter.counterBuilder("messaging.client.consumed.messages").setUnit("{message}").build()
        val work: LongCounter = meter.counterBuilder("jpgmq.maintenance.work").build()
        val bufferRecords: LongHistogram = meter.histogramBuilder("jpgmq.producer.batch.records").ofLongs().build()
        val bufferBytes: LongHistogram = meter.histogramBuilder("jpgmq.producer.batch.bytes").ofLongs().setUnit("By").build()
        val queueDuration: DoubleHistogram = seconds("jpgmq.producer.queue.duration")
        val pendingTopics: LongHistogram = meter.histogramBuilder("jpgmq.maintenance.pending_topics").ofLongs().build()
        val maintenanceErrors: LongCounter = meter.counterBuilder("jpgmq.maintenance.failures").build()
        val assigned: LongHistogram = meter.histogramBuilder("jpgmq.group.assigned_partitions").ofLongs().build()
        val transfers: LongCounter = meter.counterBuilder("jpgmq.group.assignment_changes").build()
        val unattempted: LongCounter = meter.counterBuilder("jpgmq.producer.unattempted.messages").build()

        private fun seconds(name: String): DoubleHistogram = meter.histogramBuilder(name).setUnit("s")
            .setExplicitBucketBoundariesAdvice(durationBuckets).build()

        fun start(name: String, topic: Topic?, group: String?, kind: SpanKind, root: Boolean) = Observation.start(this, name, topic, group, kind, root)
    }
}
