package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import io.opentelemetry.context.Context
import io.opentelemetry.context.ContextStorage
import io.opentelemetry.context.ImplicitContextKeyed
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class PublisherFailureTest {
    private val topic = Topic(1, TopicConfig("events", 1), 500)

    @Test fun `a failed trace attachment answers the waiting publisher before checkout`() {
        val context = object : Context by Context.root() {
            override fun with(value: ImplicitContextKeyed): Context = this
            override fun makeCurrent(): Nothing = throw OutOfMemoryError("attach")
        }
        val config = PublisherConfig {
            automaticCleanup = false
            openTelemetry = object : OpenTelemetry by OpenTelemetry.noop() {}
        }
        val pool = object : DataSource by PGSimpleDataSource() {
            override fun getConnection(): Nothing = error("unexpected checkout")
        }
        Publisher(pool, config).use { publisher ->
            val call = FutureTask {
                ContextStorage.get().attach(context).use { publisher.publish(PublishRecord(topic, null)) }
            }
            val caller = Thread.startVirtualThread(call)
            try {
                val error = assertThrows(ExecutionException::class.java) { call.get(3, SECONDS) }.cause
                assertEquals(WriteOutcome.NOT_COMMITTED, assertInstanceOf(PublicationException::class.java, error).outcome)
                assertInstanceOf(OutOfMemoryError::class.java, error?.cause)
                assertTrue("memory" in error?.message.orEmpty())
            } finally { caller.interrupt() }
        }
    }

    @Test fun `shared receipts expose independent exceptions even after interruption`() {
        val work = Work()
        val error = SQLException("rejected", "23514")
        val restore = SQLException("recycle failed")
        val rejection = PublicationException(WriteOutcome.NOT_COMMITTED, error).apply { addSuppressed(restore) }
        Thread.currentThread().interrupt()
        val pending = assertThrows(PublishInterruptedException::class.java) { Receipt(work, 0, 1).await(null) }.pending!!
        work.result.completeExceptionally(rejection)
        val first = assertThrows(PublicationException::class.java) { Receipt(work, 1, 1).await(null) }
        val second = assertThrows(PublicationException::class.java) { Receipt(work, 2, 1).await(null) }
        val late = assertThrows(ExecutionException::class.java) { pending.get(3, SECONDS) }.cause
        assertSame(restore, first.suppressed.single())
        first.addSuppressed(IllegalStateException("caller cleanup"))
        assertEquals(4, setOf(rejection, first, second, late).size)
        for (other in listOf(second, assertInstanceOf(PublicationException::class.java, late))) {
            assertEquals(WriteOutcome.NOT_COMMITTED, other.outcome)
            assertSame(error, other.cause)
            assertSame(restore, other.suppressed.single())
        }
    }

    @Test fun `write failures lead with the cause and SQLSTATE`() {
        val failure = SQLException("Pool exhausted", "08006")
        for (error in listOf(PublicationException(WriteOutcome.UNKNOWN, failure), CommitException(WriteOutcome.UNKNOWN, failure))) {
            assertSame(failure, error.cause)
            assertEquals("08006", error.sqlState)
            assertTrue(error.message!!.startsWith("Pool exhausted (SQLSTATE 08006)"))
        }
    }

    @Test fun `flush rejects a negative timeout even with nothing to drain`() {
        Publisher(PGSimpleDataSource(), PublisherConfig { automaticCleanup = false }).use {
            assertThrows(IllegalArgumentException::class.java) { it.flush(Duration.ofNanos(-1)) }
            it.flush(Duration.ZERO)
        }
    }

    @Test fun `an interrupted checkout cannot strand the next lingering batch`() {
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val pool = object : DataSource by PGSimpleDataSource() {
            override fun getConnection(): Nothing {
                entered.countDown()
                check(release.await(3, SECONDS))
                Thread.currentThread().interrupt()
                throw SQLException("interrupted")
            }
        }
        val publisher = Publisher(pool, PublisherConfig {
            automaticCleanup = false
            maxInFlightRequests = 1
            batchSize = 65
            linger = Duration.ofMillis(100)
        })
        try {
            val first = publisher.send(PublishRecord(topic, byteArrayOf(1)))
            assertTrue(entered.await(3, SECONDS))
            val next = publisher.send(PublishRecord(topic, null))
            release.countDown()
            for (receipt in listOf(first, next)) {
                val error = assertThrows(ExecutionException::class.java) { receipt.get(3, SECONDS) }
                assertInstanceOf(PublicationException::class.java, error.cause)
            }
        } finally {
            release.countDown()
            publisher.close(Duration.ofSeconds(1))
        }
    }
}
