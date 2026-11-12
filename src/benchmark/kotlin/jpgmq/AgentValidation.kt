package jpgmq

import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.api.trace.Span
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.yield
import org.postgresql.ds.PGSimpleDataSource
import java.time.Duration
import java.util.UUID

// A separate JVM with only main runtime dependencies; the agent owns the SDK/exporters.
object AgentValidation {
    @JvmStatic fun main(args: Array<String>) = runBlocking<Unit> {
        val enabled = args.single() != "disabled"
        val name = "jpgmq_agent_${UUID.randomUUID().toString().replace("-", "")}"
        val admin = source("postgres", "postgres")
        admin.connection.use { it.createStatement().use { statement ->
            statement.execute("CREATE ROLE $name LOGIN PASSWORD 'jpgmq-test'")
            try { statement.execute("CREATE DATABASE $name OWNER $name TEMPLATE template0") }
            catch (error: Throwable) { statement.execute("DROP ROLE $name"); throw error }
        } }
        try {
            val source = source(name, name)
            Jpgmq.initialize(source)
            val topic = source.connection.use { connection ->
                connection.autoCommit = false
                Jpgmq.createTopic(connection, TopicConfig("agent", 2)).also { connection.commit() }
            }
            val tracer = GlobalOpenTelemetry.getOrNoop().getTracer("jpgmq-validation")
            val origins = List(2) { tracer.spanBuilder("origin-$it").startSpan() }
            val headers = listOf(Header("binary", byteArrayOf(-1, 0)), Header("binary", byteArrayOf(7)))
            AsyncPublisher(source, topic, AsyncPublisherConfig(maxBatchRecords = 2)).use { producer ->
                val submitted = origins.mapIndexed { index, origin -> origin.makeCurrent().use {
                    async(Dispatchers.Default) {
                        yield()
                        withContext(Dispatchers.IO) {
                            check(Span.current().spanContext.traceId == origin.spanContext.traceId) { "Agent lost the coroutine submission context." }
                            producer.submit(PublishRecord(byteArrayOf(index.toByte()), headers = headers, partition = 0))
                        }
                    }
                } }.awaitAll()
                producer.flush(); submitted.forEach { it.await() }
            }
            Publisher(source, topic).publish(PublishRecord(byteArrayOf(2), headers = headers, partition = 1))
            val processing = tracer.spanBuilder("processing").startSpan()
            val captured = processing.makeCurrent().use {
                Consumer(source, topic, GroupConfig("agent", InitialOffset.EARLIEST)).use { consumer ->
                    val batch = consumer.poll(wait = Duration.ZERO)
                    check(batch.records.size == 3)
                    check(batch.records.all { it.headers.take(2) == headers })
                    val contexts = batch.records.map { record ->
                        record.headers.lastOrNull { it.name == "jpgmq.otel.traceparent" }?.value?.let { String(it, Charsets.US_ASCII) }
                    }
                    if (enabled) {
                        check(contexts.take(2).map { it!!.split('-')[2] }.toSet() == origins.map { it.spanContext.spanId }.toSet())
                        check(contexts.all { it != null })
                    } else check(contexts.all { it == null })
                    consumer.commit(batch)
                    contexts
                }
            }
            processing.end(); origins.forEach { it.end() }
            val contextJson = captured.joinToString(",") { it?.let { context -> "\"$context\"" } ?: "null" }
            println("AGENT_RESULT {\"mode\":\"${args.single()}\",\"contexts\":[$contextJson],\"processing\":\"${processing.spanContext.spanId}\"}")
        } finally {
            admin.connection.use { it.createStatement().use { statement ->
                try { statement.execute("DROP DATABASE $name WITH (FORCE)") } finally { statement.execute("DROP ROLE $name") }
            } }
        }
    }
    private fun source(database: String, userName: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1")); setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt() ?: 55432))
        databaseName = database; user = userName; password = "jpgmq-test"; connectTimeout = 5; socketTimeout = 15
    }
}
