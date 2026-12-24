package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.api.common.Attributes
import io.opentelemetry.api.trace.SpanContext
import io.opentelemetry.api.trace.TraceFlags
import io.opentelemetry.api.trace.TraceState
import io.opentelemetry.api.trace.propagation.W3CTraceContextPropagator
import io.opentelemetry.context.Scope
import io.opentelemetry.context.propagation.ContextPropagators
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.metrics.data.MetricData
import io.opentelemetry.sdk.metrics.data.MetricDataType
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.testing.exporter.InMemorySpanExporter
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.data.SpanData
import io.opentelemetry.sdk.trace.export.SimpleSpanProcessor
import io.opentelemetry.sdk.trace.samplers.Sampler
import java.lang.reflect.InvocationHandler
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.lang.reflect.Proxy

/** An application's OpenTelemetry that keeps everything in memory. */
internal class Observed(sampler: Sampler = Sampler.parentBased(Sampler.alwaysOn())) : AutoCloseable {
    private val exporter = InMemorySpanExporter.create()
    private val reader = InMemoryMetricReader.create()
    val api: OpenTelemetrySdk = OpenTelemetrySdk.builder()
        .setPropagators(ContextPropagators.create(W3CTraceContextPropagator.getInstance()))
        .setTracerProvider(SdkTracerProvider.builder().setSampler(sampler)
            .addSpanProcessor(SimpleSpanProcessor.create(exporter)).build())
        .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
        .build()

    val spans: List<SpanData> get() = exporter.finishedSpanItems
    fun span(name: String) = spans.single { it.name == name }

    fun metrics(): Map<String, MetricData> = reader.collectAllMetrics().associateBy { it.name }

    /** Sums and gauges as they are, histograms as the number of measurements. */
    fun values(name: String): Map<String, Long> = metrics()[name]?.let(::values).orEmpty()

    fun <T> within(name: String, action: (SpanContext) -> T): T {
        val span = api.getTracer("application").spanBuilder(name).startSpan()
        return span.makeCurrent().use { action(span.spanContext) }.also { span.end() }
    }

    override fun close() = api.close()
}

/** Values without the attribute names, in the order of the names. */
internal fun label(attributes: Attributes): String =
    attributes.asMap().entries.sortedBy { it.key.key }.joinToString(" ") { "${it.value}" }

internal fun values(metric: MetricData): Map<String, Long> = when (metric.type) {
    MetricDataType.HISTOGRAM -> metric.histogramData.points.associate { label(it.attributes) to it.count }
    MetricDataType.LONG_SUM -> metric.longSumData.points.associate { label(it.attributes) to it.value }
    else -> metric.longGaugeData.points.associate { label(it.attributes) to it.value }
}

internal fun remote(n: Int, sampled: Boolean = true): SpanContext = SpanContext.createFromRemoteParent(
    "%032x".format(n), "%016x".format(n), if (sampled) TraceFlags.getSampled() else TraceFlags.getDefault(), TraceState.getDefault())

internal fun current(context: SpanContext): Scope = io.opentelemetry.api.trace.Span.wrap(context).makeCurrent()

internal fun traceparent(context: SpanContext) =
    Header("traceparent", "00-${context.traceId}-${context.spanId}-${context.traceFlags.asHex()}".toByteArray())

internal fun List<Header>.text() = map { "${it.name}=${it.value.decodeToString()}" }

/** The same instance, but [before] sees every single call of the API and can throw. */
internal fun failing(api: OpenTelemetry, before: (String) -> Unit): OpenTelemetry =
    Failing(api, before).proxy(OpenTelemetry::class.java) as OpenTelemetry

private class Failing(val target: Any, private val before: (String) -> Unit) : InvocationHandler {
    fun proxy(type: Class<*>): Any = Proxy.newProxyInstance(type.classLoader, arrayOf(type), this)

    override fun invoke(proxy: Any, method: Method, args: Array<Any?>?): Any? {
        if (method.declaringClass != Any::class.java) before("${method.declaringClass.simpleName}.${method.name}")
        val real = args.orEmpty().map(::bare).toTypedArray()
        val result = try { method.invoke(target, *real) } catch (error: InvocationTargetException) { throw error.targetException }
        val type = method.returnType
        return when {
            result === target -> proxy
            result != null && type.isInterface && type.name.startsWith("io.opentelemetry.") && !type.name.endsWith(".Context") ->
                Failing(result, before).proxy(type)
            else -> result
        }
    }

    private fun bare(value: Any?): Any? = when {
        value is Array<*> -> java.lang.reflect.Array.newInstance(value.javaClass.componentType, value.size).also {
            value.forEachIndexed { i, item -> java.lang.reflect.Array.set(it, i, bare(item)) }
        }
        value != null && Proxy.isProxyClass(value.javaClass) -> (Proxy.getInvocationHandler(value) as? Failing)?.target ?: value
        else -> value
    }
}
