package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.TimeUnit.MILLISECONDS
import javax.sql.DataSource
import org.postgresql.ds.PGSimpleDataSource

internal class CleanupScheduleTest {
    @Test fun `the pass target is independent of cancellation and automatic work rests after each loan`() {
        val pool = PGSimpleDataSource()
        var pause = 12.5
        val schedule = CleanupSchedule(pass = { _, _, timeout, aim, automatic, _ ->
            assertEquals(250, aim)
            assertTrue(timeout.toMillis() > aim)
            assertTrue(automatic)
            CleanupPass(1, null, null, pause, false, false, 1)
        })
        assertEquals(12_500_000L, schedule.run(pool, null))
        pause = 2000.0
        assertEquals(2000L, MILLISECONDS.convert(Duration.ofNanos(schedule.run(pool, null))))
        repeat(100) { assertTrue(schedule.startDelay() in 1_000_000_000L..5_000_000_000L) }
    }

    @Test fun `a fatal cleanup failure releases the registry and close waiter`() {
        val failure = OutOfMemoryError("checkout")
        val pool = object : DataSource by PGSimpleDataSource() {
            override fun getConnection(): Nothing = throw failure
        }
        val stopped = java.util.concurrent.CompletableFuture<Throwable>()
        val registry = CleanupRegistry { task ->
            Thread.ofVirtual().uncaughtExceptionHandler { _, error -> stopped.complete(error) }.start(task)
        }
        val handle = registry.register(pool, MaintenanceConfig())
        assertSame(failure, stopped.get(3000, MILLISECONDS))
        handle.stop()
        handle.await(System.nanoTime() + MILLISECONDS.toNanos(1000))
        assertNull(registry.current(pool))
    }

    @Test fun `explicit cleanup can choose a target within its request limit`() {
        val config = MaintenanceConfig {
            passTarget = Duration.ofMillis(250)
            requestTimeout = Duration.ofSeconds(4)
        }
        assertEquals(250L, config.passTarget.toMillis())
        assertEquals(7500L, MaintenanceConfig().passTarget.toMillis())
        assertThrows(IllegalArgumentException::class.java) {
            MaintenanceConfig { passTarget = Duration.ZERO }
        }
        assertThrows(IllegalArgumentException::class.java) {
            MaintenanceConfig { passTarget = Duration.ofMinutes(1) }
        }
    }
}
