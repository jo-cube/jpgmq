package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.sql.Statement
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.Condition
import java.util.concurrent.locks.LockSupport
import javax.sql.DataSource

@Timeout(15)
class ConnectionLoansTest {
    private val events = CopyOnWriteArrayList<String>()
    private val stopped = AtomicBoolean()
    private var checkout: () -> Unit = {}
    private var abort: () -> Unit = {}
    private var cancel: () -> Unit = {}
    private var close: () -> Unit = {}
    private val source = fake<DataSource> { method ->
        check(method == "getConnection")
        checkout()
        fake<Connection> { operation ->
            when (operation) {
                "abort" -> { events.add("abort"); abort() }
                "close" -> { events.add("close"); close() }
                "isClosed" -> false
                "prepareStatement" -> fake<PreparedStatement> {
                    when (it) {
                        "cancel" -> { events.add("cancel"); cancel() }
                        "close" -> events.add("statement close")
                        else -> error(it)
                    }
                }
                else -> error(operation)
            }
        }
    }
    private val loans = ConnectionLoans(source) { check(!stopped.get()) { "stopped" } }

    @Test fun `only an ordinary return restores the session and closes once`() {
        val loan = loans.connection
        loan.close { events.add("restore") }
        loans.abort()
        loan.close()
        assertEquals(listOf("restore", "close"), events)
    }

    @Test fun `stop cannot enter during restoration or close`() {
        val loan = loans.connection
        close = { loans.abort() }
        loan.close { loans.abort() }
        assertEquals(listOf("close"), events)
    }

    @Test fun `stale snapshot cannot cancel a loan that retired while another abort was blocked`() {
        val first = loans.connection
        val second = loans.connection
        abort = { second.close() }
        loans.abort()
        first.close()
        assertEquals(listOf("abort", "close", "close"), events)
    }

    @Test fun `stop while waiting for checkout is observed before work`() {
        val entered = CountDownLatch(1)
        val allow = CountDownLatch(1)
        checkout = { entered.countDown(); allow.awaitGate() }
        Executors.newSingleThreadExecutor().use { executor ->
            val result = executor.submit<Throwable?> {
                runCatching { loans.connection.use { events.add("work") } }.exceptionOrNull()
            }
            try {
                entered.awaitGate()
                stopped.set(true)
                loans.abort()
            } finally { allow.countDown() }
            assertEquals("stopped", result.get(5, SECONDS)?.message)
        }
        assertThrows(IllegalStateException::class.java) { loans.connection }
        assertEquals(listOf("close"), events)
    }

    @Test fun `cleanup borrows after stop and stays outside cancellation`() {
        stopped.set(true)
        loans.borrow(cleanup = true).use { loans.abort() }
        assertEquals(listOf("close"), events)
    }

    @Test fun `completed cancel skips restoration and eviction errors do not escape`() {
        val loan = loans.connection
        loan.prepareStatement("query").use { loans.abort() }
        close = { throw SQLException("aborted", "08003") }
        loan.close { fail<Unit>("cancelled session was restored") }
        assertEquals(listOf("cancel", "abort", "statement close", "close", "close"), events)
    }

    @Test fun `ordinary close failure is still reported after release retry`() {
        val failure = SQLException("pool failed")
        close = { close = {}; throw failure }
        assertSame(failure, assertThrows(SQLException::class.java) { loans.connection.closeBorrowed() })
        assertEquals(listOf("close", "close"), events)
    }

    @Test fun `an abort Error is reported and does not strand this or the next loan`() {
        val failure = AbstractMethodError("abort")
        val first = loans.connection
        val second = loans.connection
        val failures = mutableListOf<Throwable>()
        abort = { throw failure }
        loans.abort { failures.add(it) }
        assertEquals(listOf(failure, failure), failures)
        first.close()
        second.close()
        assertEquals(listOf("abort", "abort", "abort", "close", "abort", "close"), events)
    }

    @Test fun `discard survives errors from unwrap and both closes`() {
        val refusing = object : DataSource by source {
            override fun getConnection(): Connection = object : Connection by source.connection {
                override fun <T> unwrap(type: Class<T>): T = throw AbstractMethodError("unwrap")
                override fun isClosed(): Boolean = throw AbstractMethodError("status")
            }
        }
        val registry = ConnectionLoans(refusing) {}
        abort = { throw SQLException("unsupported") }
        close = { throw AbstractMethodError("close") }
        registry.connection.use { registry.abort() }
        assertEquals(listOf("abort", "abort", "close", "close"), events)
    }

    @Test fun `failed statement snapshot leaves cancellation available to the next stop`() {
        val loan = loans.connection
        // Fail the copy without exhausting the heap or parking an owner on a broken drain.
        val pending = object : ArrayList<Statement>() {
            var fail = true
            override val size: Int get() {
                if (fail) throw AssertionError("snapshot")
                return super.size
            }
        }
        loan.javaClass.getDeclaredField("statements").apply { isAccessible = true }.set(loan, pending)
        assertEquals("snapshot", assertThrows(AssertionError::class.java) { loans.abort() }.message)
        pending.fail = false
        loans.abort()
        assertEquals(listOf("abort"), events)
        loan.close()
    }

    @Test fun `stop after registration can cancel before checkout reaches the caller`() {
        val registered = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val borrowed = AtomicBoolean()
        checkout = { borrowed.set(true) }
        val registry = ConnectionLoans(source) {
            if (borrowed.get()) {
                registered.countDown()
                resume.awaitGate()
                check(!stopped.get()) { "stopped" }
            }
        }
        Executors.newSingleThreadExecutor().use { worker ->
            val result = worker.submit<Throwable?> {
                runCatching { registry.connection.use { events.add("work") } }.exceptionOrNull()
            }
            try {
                registered.awaitGate()
                stopped.set(true)
                registry.abort()
                assertEquals(listOf("abort"), events)
            } finally { resume.countDown() }
            assertEquals("stopped", result.get(5, SECONDS)?.message)
            assertEquals(listOf("abort", "close"), events)
        }
    }

    @Test fun `failed statement cancel still aborts and only the owner retries a rejected abort`() {
        cancel = { throw SQLException("cancel failed") }
        abort = { abort = {}; throw SQLException("abort failed") }
        val loan = loans.connection
        val statement = loan.prepareStatement("query")
        loans.abort { events.add(it.message!!) }
        assertEquals(listOf("cancel", "abort", "abort failed"), events)
        statement.close()
        loan.close { events.add("restore") }
        assertEquals(listOf("cancel", "abort", "abort failed", "statement close", "abort", "close"), events)
    }

    @Test fun `two stops coalesce and an interrupted owner drains both JDBC calls`() {
        val inCancel = CountDownLatch(1)
        val allowCancel = CountDownLatch(1)
        val inAbort = CountDownLatch(1)
        val allowAbort = CountDownLatch(1)
        val ready = CountDownLatch(1)
        val owner = AtomicReference<Thread>()
        cancel = { inCancel.countDown(); allowCancel.awaitGate() }
        abort = { inAbort.countDown(); allowAbort.awaitGate() }
        Executors.newFixedThreadPool(3).use { workers ->
            val returned = workers.submit<Boolean> {
                owner.set(Thread.currentThread())
                loans.connection.use { loan ->
                    loan.prepareStatement("query").use {
                        ready.countDown()
                        inCancel.awaitGate()
                    }
                }
                Thread.interrupted()
            }
            try {
                ready.awaitGate()
                val first = workers.submit { loans.abort() }
                inCancel.awaitGate()
                workers.submit { loans.abort() }.get(5, SECONDS)
                val until = System.nanoTime() + SECONDS.toNanos(5)
                while (LockSupport.getBlocker(owner.get()) !is Condition) {
                    check(System.nanoTime() < until)
                    Thread.yield()
                }
                owner.get().interrupt()
                allowCancel.countDown()
                inAbort.awaitGate()
                assertEquals(listOf("cancel", "statement close", "abort"), events)
                allowAbort.countDown()
                first.get(5, SECONDS)
                assertTrue(returned.get(5, SECONDS))
                assertEquals(listOf("cancel", "statement close", "abort", "close"), events)
            } finally {
                allowCancel.countDown()
                allowAbort.countDown()
            }
        }
    }

    private fun CountDownLatch.awaitGate() = check(await(5, SECONDS))

    private inline fun <reified T> fake(crossinline call: (String) -> Any?): T =
        Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, _ ->
            call(method.name)
        } as T
}
