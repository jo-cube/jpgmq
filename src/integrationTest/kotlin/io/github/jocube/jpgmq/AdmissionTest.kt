package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

internal class AdmissionTest : StorageFixture() {
    @ParameterizedTest @ValueSource(strings = ["release", "timeout", "interrupt", "close"])
    fun `waiting for an immediate slot`(action: String) {
        val limit = 3
        val entered = CountDownLatch(limit)
        val record = PublishRecord(topic, null, partition = 0)
        val timeout = if (action == "timeout") Duration.ofMillis(100) else Duration.ofSeconds(15)
        oneSlot(source) { connectionTimeout = 15000 }.use { pool ->
            val probe = object : DataSource by pool {
                override fun getConnection(): Connection {
                    entered.countDown()
                    return pool.connection
                }
            }
            Publisher(probe, PublisherConfig {
                maxBlock = timeout
                maxInFlightRequests = limit
            }).use { p ->
                Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                    source.connection.use { gate ->
                        gate.autoCommit = false
                        gate.createStatement().use { it.execute("SELECT * FROM jpgmq.heads WHERE partition_id=0 FOR UPDATE") }
                        val first = List(limit) { tasks.submit<Long> { p.publish(record).offset } }
                        val extra = FutureTask { runCatching { p.publish(record).offset } }
                        try {
                            entered.pass()
                            waitForBlocker(gate)
                            val waiter = Thread.startVirtualThread(extra)
                            if (action != "timeout") {
                                eventually { extra.isDone || waiter.state == Thread.State.TIMED_WAITING }
                                assertFalse(extra.isDone)
                            }
                            when (action) {
                                "interrupt" -> {
                                    waiter.interrupt()
                                    val e = extra.get(5, SECONDS).exceptionOrNull()
                                    assertNull(assertInstanceOf(PublishInterruptedException::class.java, e).pending)
                                }
                                "timeout", "close" -> {
                                    if (action == "close") tasks.submit { p.close() }
                                    val e = assertInstanceOf(PublicationException::class.java, extra.get(5, SECONDS).exceptionOrNull())
                                    assertEquals(PublicationOutcome.NOT_COMMITTED, e.outcome)
                                    if (action == "timeout") assertInstanceOf(TimeoutException::class.java, e.cause)
                                    else assertTrue(e.message!!.contains("closed"))
                                }
                            }
                        } finally { gate.rollback() }
                        val offsets = first.map { it.get(10, SECONDS) }.toMutableList()
                        if (action == "release") offsets.add(extra.get(5, SECONDS).getOrThrow())
                        assertEquals(offsets.indices.map { it.toLong() }, offsets.sorted())
                        assertEquals(offsets.size.toString(), scalar("SELECT count(*) FROM jpgmq.messages_events"))
                    }
                }
            }
        }
    }
}
