package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit.SECONDS

internal class InterruptTest : StorageFixture() {
    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `publish waiting ends without disturbing database work`(virtual: Boolean) = interrupt(virtual, false)

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `blocked send interruption has no pending record`(virtual: Boolean) = interrupt(virtual, true)

    private fun interrupt(virtual: Boolean, send: Boolean) {
        val gate = Gate(source)
        val event = PublishRecord(topic, null, null, partition = 0)
        Publisher(gate, PublisherConfig {
            bufferMemory = 64
            linger = Duration.ZERO
        }).use { p ->
            val first = if (send) p.send(event) else null
            val stopped = CompletableFuture<PublishInterruptedException>()
            val builder = if (virtual) Thread.ofVirtual() else Thread.ofPlatform()
            val caller = builder.start {
                try { if (send) p.send(event) else p.publish(event) }
                catch (e: PublishInterruptedException) { stopped.complete(e) }
            }
            try {
                gate.entered.pass()
                eventually { caller.state == if (send) Thread.State.TIMED_WAITING else Thread.State.WAITING }
                caller.interrupt()
                val pending = stopped.get(5, SECONDS).pending
                assertEquals(send, pending == null)
                assertFalse(gate.owner.isInterrupted)
                gate.proceed.countDown()
                val result = first?.get(5, SECONDS) ?: pending!!.get(5, SECONDS).single()
                assertEquals(0L, result.offset)
                assertEquals(1L, p.publish(event).offset)
            } finally { gate.proceed.countDown() }
        }
        assertEquals(2, gate.calls.get())
    }
}
