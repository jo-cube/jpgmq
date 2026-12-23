package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.time.Duration
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS

internal class AdmissionTest : StorageFixture() {
    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `immediate calls queue at the pool and survive caller interruption`(interrupt: Boolean) {
        val count = 32
        val slots = 4
        oneSlot(source) { maximumPoolSize = slots; connectionTimeout = 15000 }.use { pool ->
            Publisher(pool, PublisherConfig { maxBlock = Duration.ZERO }).use { p ->
                source.connection.use { gate ->
                    gate.autoCommit = false
                    gate.createStatement().use { it.execute("SELECT FROM jpgmq.heads WHERE partition_id=0 FOR UPDATE") }
                    val results = List(count) { i ->
                        FutureTask { runCatching { p.publish(PublishRecord(topic, byteArrayOf(i.toByte()), partition = 0)) } }
                    }
                    val callers = results.map { Thread.startVirtualThread(it) }
                    try {
                        val stats = pool.hikariPoolMXBean
                        eventually {
                            results.any { it.isDone } ||
                                stats.activeConnections == slots && stats.threadsAwaitingConnection == count - slots
                        }
                        assertEquals(count - slots, stats.threadsAwaitingConnection)
                        waitForBlocker(gate)
                        if (interrupt) {
                            callers.forEach { it.interrupt() }
                            results.forEach { assertTrue(it.get(5, SECONDS).exceptionOrNull() is PublishInterruptedException) }
                        }
                    } finally { gate.rollback() }
                    val offsets = results.map {
                        val result = it.get(5, SECONDS)
                        if (interrupt) (result.exceptionOrNull() as PublishInterruptedException).pending!!.get(5, SECONDS).single().offset
                        else result.getOrThrow().offset
                    }
                    assertEquals(List(count) { it.toLong() }, offsets.sorted())
                    assertEquals(List(count) { it.toString() }, db.query(
                        "SELECT get_byte(vals[1],0) FROM jpgmq.log_${topic.id} ORDER BY 1"))
                }
            }
        }
    }
}
