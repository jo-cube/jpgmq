package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.time.Duration
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS

internal class AdmissionTest : StorageFixture() {
    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `immediate calls share a blocked partition and survive caller interruption`(interrupt: Boolean) {
        val count = 32
        val slots = 2
        oneSlot(source) { maximumPoolSize = slots; connectionTimeout = 15000 }.use { pool ->
            Publisher(pool, PublisherConfig {
                automaticCleanup = false
                maxInFlightPerPartition = 1
                maxBlock = Duration.ZERO
            }).use { p ->
                source.connection.use { gate ->
                    gate.autoCommit = false
                    gate.createStatement().use { it.execute("SELECT FROM jpgmq.heads WHERE partition_id=0 FOR UPDATE") }
                    val results = List(count) { i ->
                        FutureTask { runCatching { p.publish(PublishRecord(topic, null, byteArrayOf(i.toByte()), partition = 0)) } }
                    }
                    try {
                        val stats = pool.hikariPoolMXBean
                        val callers = results.mapIndexed { i, task ->
                            Thread.startVirtualThread(task).also { if (i == 0) waitForBlocker(gate) }
                        }
                        eventually { callers.all { it.state == Thread.State.WAITING } }
                        assertEquals(1, stats.activeConnections)
                        assertEquals(0, stats.threadsAwaitingConnection)
                        assertEquals(0L, p.publish(PublishRecord(topic, null, null, partition = 1)).offset)
                        p.flush(Duration.ZERO) // Only sends belong to the flush prefix.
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
                    assertEquals("2", scalar("SELECT count(*) FROM jpgmq.log_${topic.id} WHERE partition_id=0"))
                    assertEquals(List(count) { it.toString() }, db.query(
                        "SELECT get_byte(value_bytes,0) FROM jpgmq.messages_events WHERE partition=0 ORDER BY 1"))
                }
            }
        }
    }
}
