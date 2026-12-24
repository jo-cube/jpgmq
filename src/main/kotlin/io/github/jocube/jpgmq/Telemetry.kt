package io.github.jocube.jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.AttributeKey
import io.opentelemetry.api.common.AttributeKey.stringKey
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.metrics.DoubleHistogram
import io.opentelemetry.api.metrics.LongCounter
import io.opentelemetry.api.metrics.Meter
import io.opentelemetry.api.metrics.ObservableDoubleMeasurement
import io.opentelemetry.api.metrics.ObservableLongMeasurement
import io.opentelemetry.api.trace.Span
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.SpanKind
import io.opentelemetry.api.trace.StatusCode
import io.opentelemetry.context.Context
import io.opentelemetry.context.propagation.TextMapGetter
import org.slf4j.LoggerFactory
import java.lang.ref.WeakReference
import java.sql.SQLException
import java.time.Instant
import java.util.IdentityHashMap
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit.MINUTES
import java.util.concurrent.TimeUnit.NANOSECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicBoolean

/** Reads trace headers for an OpenTelemetry propagator. The last of several headers with one name counts. */
public object HeaderGetter : TextMapGetter<List<Header>> {
    @Suppress("OVERRIDE_DEPRECATION") // Required by earlier TextMapGetter versions.
    override fun keys(carrier: List<Header>): Iterable<String> = carrier.map { it.name }

    override fun get(carrier: List<Header>?, key: String): String? =
        carrier?.lastOrNull { it.name == key }?.value?.decodeToString()
}

// The messaging conventions are still in development. Every name that
// leaves the library is in this block and in docs/observability.md.
private const val SCOPE = "jpgmq"
private val SYSTEM = stringKey("messaging.system.name")
private val OPERATION = stringKey("messaging.operation.name")
private val TYPE = stringKey("messaging.operation.type")
private val DESTINATION = stringKey("messaging.destination.name")
private val GROUP = stringKey("messaging.consumer.group.name")
private val COUNT: AttributeKey<Long> = AttributeKey.longKey("messaging.batch.message_count")
private val ERROR = stringKey("error.type")
private val WORK = stringKey("jpgmq.cleanup.operation")

internal enum class Call(val type: String) {
    PUBLISH("send"), PUBLISH_IN_TRANSACTION("send"), SEND("send"), POLL("receive"), COMMIT("settle");

    val label = name.lowercase()
}

private enum class Gauge(val label: String, val unit: String, val description: String) {
    LAG("jpgmq.consumer.lag", "{message}", "Offsets between the next delivery and the head, as of the last read."),
    PARTITIONS("jpgmq.consumer.partitions", "{partition}", "Partitions assigned to the consumers of this process."),
    WAITING("jpgmq.send.buffer.messages", "{message}", "Messages accepted by send and not stored yet."),
    WAITING_BYTES("jpgmq.send.buffer.size", "By", "What these messages take from bufferMemory."),
    OVERDUE("jpgmq.cleanup.overdue_topics", "{topic}", "Topics whose cleanup is overdue or failing, as of the last report."),
}

private fun errorType(error: Throwable): String = when (error) {
    is PublicationException -> error.outcome.name.lowercase()
    is PublishInterruptedException -> "not_committed"
    is CommitException -> error.outcome.name.lowercase()
    is ExpiredMessagesException -> "messages_expired"
    is DataLossException -> "data_loss"
    is SQLException -> errorType(error.sqlState)
    else -> "_OTHER"
}

private fun errorType(state: String?) = when (state) {
    "57014" -> "timeout"
    "42501" -> "permission_denied"
    else -> "database"
}

private fun labels(vararg pairs: Pair<AttributeKey<String>, String?>): Attributes =
    Attributes.builder().also { for ((key, value) in pairs) if (value != null) it.put(key, value) }.build()

private val seconds = listOf(0.005, 0.01, 0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1.0, 2.5, 5.0, 7.5, 10.0)
internal const val MAX_LINKS = 128
private val reportNanos = MINUTES.toNanos(5)

private val warned = AtomicBoolean()

// Nothing a provider throws may reach messaging. Errors of the JVM itself pass.
private inline fun <T> guarded(action: () -> T): T? = try { action() } catch (error: Throwable) {
    if (error is VirtualMachineError) throw error
    if (warned.compareAndSet(false, true)) runCatching {
        LoggerFactory.getLogger(Telemetry::class.java).warn("OpenTelemetry failed. Messaging continues. Check the provider. {}", error.diagnostic())
    }
    null
}

// Guard provider calls separately. Never catch or retry the work itself.
internal inline fun <T> Context?.during(work: () -> T): T {
    if (this == null) return work()
    val scope = guarded { makeCurrent() }
    try { return work() } finally { guarded { scope?.close() } }
}

// Schedule long-lived work outside any request, even if an agent wraps the task.
internal inline fun <T> detached(start: () -> T): T = guarded { Context.root() }.during(start)

/** Encoded trace headers, ready to join the headers of a message. */
internal class TraceHeaders(encoded: String) {
    private val alone = encoded
    private val size = encoded.toByteArray().size

    fun cost(headers: String?): Int = if (headers == null) size else size - 1
    fun join(headers: String?): String = if (headers == null) alone else headers.dropLast(1) + "," + alone.drop(1)
    fun remove(headers: String): String? =
        if (headers.length == alone.length) null else headers.dropLast(alone.length) + "]"
}

/** Where a message sent through the buffer came from. [headers] is null if there is nothing to add. */
internal class Origin(val context: SpanContext, val headers: TraceHeaders?)

/** What waits in the send buffer for one topic. Written under the publisher's lock, read without. */
internal class Waiting(val attributes: Attributes) {
    @Volatile var messages = 0L
        private set
    @Volatile var bytes = 0L
        private set

    fun add(count: Int, charge: Long) {
        messages += count
        bytes += charge
    }
}

/** What one open handle tells. Null without an instance, so that nothing is spent. */
internal class Telemetry private constructor(private val api: OpenTelemetry, private val group: String?) : AutoCloseable {
    private val tracer = guarded { api.tracerBuilder(SCOPE).also { t -> version?.let(t::setInstrumentationVersion) }.build() }
    private val propagator = guarded { api.propagators.textMapPropagator }
    private val meter = guarded { api.meterBuilder(SCOPE).also { m -> version?.let(m::setInstrumentationVersion) }.build() }
    private val duration = histogram("messaging.client.operation.duration",
        "Duration of messaging operation initiated by a producer or consumer client.")
    private val waited = histogram("jpgmq.send.buffer.duration", "Time the oldest message of a batch waited in the send buffer.")
    private val cleaning = histogram("jpgmq.cleanup.duration", "Duration of one step of the cleanup worker.")
    private val sentMessages = counter("messaging.client.sent.messages", "Number of messages stored by publish and send.")
    private val consumedMessages = counter("messaging.client.consumed.messages", "Number of messages that were delivered to the application.")
    private val cleanedMessages = counter("jpgmq.cleanup.messages", "Number of messages folded, expired or emptied by cleanup.")

    private fun histogram(name: String, description: String): DoubleHistogram? = guarded {
        meter?.histogramBuilder(name)?.setUnit("s")?.setDescription(description)
            ?.setExplicitBucketBoundariesAdvice(seconds)?.build()
    }

    private fun counter(name: String, description: String): LongCounter? = guarded {
        meter?.counterBuilder(name)?.setUnit("{message}")?.setDescription(description)?.build()
    }

    // Publishing

    internal inner class Publication(
        private val call: Call,
        private val topic: Topic,
        private val messages: Int,
        private val span: Span?,
        private val started: Long,
        private val storeTrace: Boolean = false,
    ) {
        val context = guarded { span?.let { Context.current().with(it) } }

        /** Before admission. A message or call that is full without the headers goes without them. */
        fun trace(records: List<PublishRecord>, messages: List<Message>) {
            guarded {
                if (span == null || !span.spanContext.isSampled) return
                val headers = if (storeTrace) context?.let(::headers) else null
                val links = HashSet<SpanContext>()
                var room = MAX_CALL_BYTES - messages.sumOf { it.bytes }
                for ((index, record) in records.withIndex()) {
                    val own = origin(record.headers)
                    if (own != null) {
                        if (links.size < MAX_LINKS && links.add(own)) span.addLink(own)
                    } else if (headers != null) room -= messages[index].attach(headers, room)
                }
            }
        }

        fun finish(error: Throwable?) {
            val type = error?.let(::errorType)
            end(span, type)
            record(call, topic, type, System.nanoTime() - started)
            // Only the application knows whether its transaction committed.
            if (type == null && call != Call.PUBLISH_IN_TRANSACTION) guarded {
                sentMessages?.add(messages.toLong(), labels(SYSTEM to SCOPE, OPERATION to call.label, DESTINATION to topic.config.name))
            }
        }
    }

    fun publishing(call: Call, records: List<PublishRecord>, single: Boolean, storeTrace: Boolean): Publication? {
        val started = System.nanoTime()
        val topic = guarded { records.firstOrNull()?.topic } ?: return null
        val own = storeTrace && guarded { records.any { origin(it.headers) == null } } == true
        val kind = if (own) SpanKind.PRODUCER else SpanKind.CLIENT
        val span = guarded { span(call, topic, kind, if (single) null else records.size)?.startSpan() }
        return Publication(call, topic, records.size, span, started, own)
    }

    /** On the caller's thread at the call. A sender thread may carry somebody else's context. */
    fun origin(record: PublishRecord, storeTrace: Boolean): Origin? = guarded {
        origin(record.headers)?.let { return Origin(it, null) }
        val context = Context.current()
        val current = Span.fromContext(context).spanContext
        if (current.isValid && current.isSampled) Origin(current, if (storeTrace) headers(context) else null) else null
    }

    private val buffers = ConcurrentHashMap<Topic, Waiting>()

    fun waiting(topic: Topic): Waiting = buffers.computeIfAbsent(topic) { Waiting(labels(DESTINATION to it.config.name)) }

    /** The batch belongs to all its callers and to none, so it starts a trace of its own. */
    fun sending(batch: Batch): Publication {
        val started = System.nanoTime()
        guarded { waited?.record((started - batch.started) / 1e9, labels(DESTINATION to batch.topic.config.name)) }
        val span = guarded {
            span(Call.SEND, batch.topic, SpanKind.CLIENT, batch.messages.size)?.setNoParent()
                ?.also { batch.origins?.forEach(it::addLink) }?.startSpan()
        }
        return Publication(Call.SEND, batch.topic, batch.messages.size, span, started)
    }

    /** The message never entered the buffer. */
    fun refused(topic: Topic, started: Long, error: Throwable) =
        record(Call.SEND, topic, if (error.cause is TimeoutException) "buffer_full" else errorType(error), System.nanoTime() - started)

    private fun headers(context: Context): TraceHeaders? {
        val added = ArrayList<Header>(2)
        propagator?.inject(context, added) { to, name, value -> to?.add(Header(name, value.toByteArray())) }
        return encodeHeaders(added, MAX_CALL_BYTES)?.let(::TraceHeaders)
    }

    private fun origin(headers: List<Header>): SpanContext? = if (headers.isEmpty()) null else
        propagator?.extract(Context.root(), headers, HeaderGetter)?.let { Span.fromContext(it).spanContext }?.takeIf { it.isValid }

    // Consuming

    private class Assigned(val attributes: Attributes, val partitions: Int, val lag: Long)
    private class Poll(val at: Long, val assigned: List<Assigned>)
    @Volatile private var poll: Poll? = null
    private lateinit var clock: () -> Long
    private var interval = 0L
    private var topics = emptyMap<Topic, Attributes>()
    private var only: Topic? = null

    fun subscribed(to: List<Topic>, interval: Long, clock: () -> Long) {
        this.clock = clock
        this.interval = interval
        topics = to.associateWith { labels(DESTINATION to it.config.name, GROUP to group) }
        only = to.singleOrNull()
    }

    // Follow the same attempts as the heartbeat deadline, including local drains.
    // A new attempt must not revive a lost assignment while the database blocks.
    fun polling() {
        val now = clock()
        val previous = poll
        poll = Poll(now, if (previous != null && now - previous.at < interval) previous.assigned else emptyList())
    }

    /** A picture for the metric reader, which must never wait for a poll. */
    fun positions(positions: Map<TopicPartition, Cursor>) {
        val partitions = HashMap<Topic, Int>()
        val lags = HashMap<Topic, Long>()
        for ((p, cursor) in positions) {
            partitions.merge(p.topic, 1, Int::plus)
            lags.merge(p.topic, maxOf(0, cursor.head - cursor.delivered), Long::plus)
        }
        val at = poll?.at ?: return
        poll = Poll(at, topics.map { (topic, attributes) -> Assigned(attributes, partitions[topic] ?: 0, lags[topic] ?: 0) })
    }

    fun current(): Context? = guarded { Context.current() }

    fun polled(records: List<ConsumerRecord>, nanos: Long) {
        // One read covers all topics, so only a single subscription can name one.
        record(Call.POLL, only, null, nanos)
        if (records.isEmpty()) return
        val counts = only?.let { mapOf(it to records.size) } ?: records.groupingBy { it.topic }.eachCount()
        for ((topic, count) in counts) guarded {
            consumedMessages?.add(count.toLong(),
                labels(SYSTEM to SCOPE, OPERATION to Call.POLL.label, DESTINATION to topic.config.name, GROUP to group))
        }
        past(Call.POLL, counts.keys.singleOrNull(), records.size, nanos, null) { span ->
            val links = HashSet<SpanContext>()
            var previous: String? = null
            for (record in records) {
                // Compare before decoding. Messages of one call often share a trace.
                if (record.encodedHeaders == previous) continue
                previous = record.encodedHeaders
                val origin = origin(record.headers) ?: continue
                if (links.add(origin)) span.addLink(origin)
                if (links.size == MAX_LINKS) break
            }
        }
    }

    fun failed(call: Call, nanos: Long, error: Throwable) = record(call, only, errorType(error), nanos)

    // A plain commit can turn out to be a no-op. Start only once there is
    // something to save, but include the wait for the worker in its duration.
    inner class Settlement(private val batch: ConsumerBatch?) {
        private val started = System.nanoTime()
        private val at = Instant.now().let { it.epochSecond * 1_000_000_000 + it.nano }
        private var active: Span? = null

        fun start(): Context? = guarded {
            val topic = only ?: batch?.ends?.keys?.mapTo(HashSet()) { it.topic }?.singleOrNull()
            active = span(Call.COMMIT, topic, SpanKind.CLIENT, batch?.size)?.setStartTimestamp(at, NANOSECONDS)?.startSpan()
            active?.let { Context.current().with(it) }
        }

        fun finish(error: Throwable?) {
            if (error != null && active == null) start()
            val nanos = System.nanoTime() - started
            val type = error?.let(::errorType)
            record(Call.COMMIT, only, type, nanos)
            end(active, type, at + nanos)
        }
    }

    // Create the span when it is over: only now is it clear that there is
    // something to tell. It ends now and lasts as long as the metric says.
    private inline fun past(call: Call, topic: Topic?, count: Int?, nanos: Long, error: String?, fill: (Span) -> Unit) {
        val now = Instant.now().let { it.epochSecond * 1_000_000_000 + it.nano }
        val span = guarded {
            span(call, topic, SpanKind.CLIENT, count)?.setStartTimestamp(now - nanos, NANOSECONDS)?.startSpan()
        } ?: return
        guarded { if (span.isRecording) fill(span) }
        end(span, error, now)
    }

    // Cleanup

    private class Report(val topics: Int, val at: Long)
    @Volatile private var report: Report? = null

    fun cleaned(step: CleanupPass, nanos: Long) {
        val done = step.done?.split(' ')
        val topic = done?.get(2)
        val error = when {
            step.denied -> "permission_denied"
            step.failure != null -> errorType(step.failure.take(5))
            done?.get(1) == "blocked" -> "blocked"
            else -> null
        }
        step(done?.get(0) ?: "look", topic, error, nanos)
        val messages = done?.get(1)?.toLongOrNull() ?: 0
        if (messages > 0) guarded { cleanedMessages?.add(messages, labels(WORK to done!![0], DESTINATION to topic)) }
    }

    fun cleanupFailed(error: Throwable, nanos: Long) = step("attempt", null, errorType(error), nanos)

    /** The next report anywhere in the database is due in five minutes. Then this one is old. */
    fun reported(topics: Int?, error: Throwable?, nanos: Long, now: Long = System.nanoTime()) {
        step("report", null, error?.let(::errorType), nanos)
        if (topics != null) report = Report(topics, now)
    }

    private fun step(kind: String, topic: String?, error: String?, nanos: Long) {
        guarded { cleaning?.record(nanos / 1e9, labels(WORK to kind, DESTINATION to topic, ERROR to error)) }
    }

    // Common

    private fun span(call: Call, topic: Topic?, kind: SpanKind, count: Int?) =
        tracer?.spanBuilder(if (topic == null) call.label else "${call.label} ${topic.config.name}")?.setSpanKind(kind)
            ?.setAllAttributes(attributes(call, topic, null))
            ?.also { if (count != null) it.setAttribute(COUNT, count.toLong()) }

    private fun end(span: Span?, error: String?, at: Long? = null) {
        if (span == null) return
        if (error != null) {
            guarded { span.setStatus(StatusCode.ERROR) }
            guarded { span.setAttribute(ERROR, error) }
        }
        guarded { if (at == null) span.end() else span.end(at, NANOSECONDS) }
    }

    private fun record(call: Call, topic: Topic?, error: String?, nanos: Long) {
        guarded { duration?.record(nanos / 1e9, attributes(call, topic, error)) }
    }

    private fun attributes(call: Call, topic: Topic?, error: String?) = labels(SYSTEM to SCOPE, OPERATION to call.label,
        TYPE to call.type, DESTINATION to topic?.config?.name, GROUP to group, ERROR to error)

    private fun read(ages: MutableMap<Attributes, Long>, add: (Gauge, Attributes, Long) -> Unit) {
        poll?.let { last ->
            val age = clock() - last.at
            for (attributes in topics.values) ages.merge(attributes, age, ::maxOf)
            if (age < interval) for (topic in last.assigned) {
                add(Gauge.PARTITIONS, topic.attributes, topic.partitions.toLong())
                if (topic.partitions > 0) add(Gauge.LAG, topic.attributes, topic.lag)
            }
        }
        for (topic in buffers.values) {
            add(Gauge.WAITING, topic.attributes, topic.messages)
            add(Gauge.WAITING_BYTES, topic.attributes, topic.bytes)
        }
        report?.let { if (System.nanoTime() - it.at < reportNanos) add(Gauge.OVERDUE, Attributes.empty(), it.topics.toLong()) }
    }

    /** The gauges of this handle end here, even if the handle needs longer to close. */
    override fun close() {
        synchronized(gauges) {
            val shared = gauges[api] ?: return
            shared.leave(this)
            if (shared.handles.isEmpty()) gauges.remove(api)
        }
    }

    // Several handles can have the same topic and group, and of two gauges with
    // the same attributes only the last would count. So add them up in one
    // callback per instance. It runs on a thread of the metric reader and takes
    // no lock. Handles are held weakly, because an abandoned one is never closed.
    private class Gauges(private val meter: Meter?) {
        val handles = CopyOnWriteArrayList<WeakReference<Telemetry>>()
        private var callback: AutoCloseable? = null

        fun join(handle: Telemetry) {
            handles.removeIf { it.refersTo(null) }
            handles.add(WeakReference(handle))
            if (callback == null) callback = guarded {
                val observers = Gauge.entries.map {
                    meter!!.gaugeBuilder(it.label).ofLongs().setUnit(it.unit).setDescription(it.description).buildObserver()
                }
                val age = meter!!.gaugeBuilder("jpgmq.consumer.last_poll").setUnit("s")
                    .setDescription("Longest time since a consumer last polled.").buildObserver()
                meter.batchCallback({ guarded { observe(observers, age) } }, age, *observers.toTypedArray())
            }
        }

        fun leave(handle: Telemetry) {
            handles.removeIf { it.refersTo(handle) || it.refersTo(null) }
            if (handles.isEmpty()) {
                guarded { callback?.close() }
                callback = null
            }
        }

        private fun observe(observers: List<ObservableLongMeasurement>, age: ObservableDoubleMeasurement) {
            val ages = LinkedHashMap<Attributes, Long>()
            val sums = LinkedHashMap<Pair<Gauge, Attributes>, Long>()
            for (handle in handles) handle.get()?.read(ages) { gauge, attributes, value ->
                sums.merge(gauge to attributes, value, Long::plus)
            }
            for ((attributes, nanos) in ages) guarded { age.record(nanos / 1e9, attributes) }
            for ((key, value) in sums) guarded { observers[key.first.ordinal].record(value, key.second) }
        }
    }

    companion object {
        private val version: String? = Telemetry::class.java.`package`?.implementationVersion
        private val gauges = IdentityHashMap<OpenTelemetry, Gauges>()

        /** The given instance or the global one. Never [GlobalOpenTelemetry.get], which would keep the application from setting its own. */
        fun open(given: OpenTelemetry?, group: String? = null): Telemetry? {
            val api = guarded { given ?: GlobalOpenTelemetry.getOrNoop() } ?: return null
            if (api === OpenTelemetry.noop()) return null
            return Telemetry(api, group).also {
                synchronized(gauges) { gauges.getOrPut(api) { Gauges(it.meter) }.join(it) }
            }
        }
    }
}
