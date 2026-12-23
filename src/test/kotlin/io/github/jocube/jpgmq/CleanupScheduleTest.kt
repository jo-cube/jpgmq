package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.TimeUnit.MILLISECONDS
import org.postgresql.ds.PGSimpleDataSource

internal class CleanupScheduleTest {
    @Test fun `the pass target is independent of cancellation and automatic work rests after each loan`() {
        val pool = PGSimpleDataSource()
        var clock = 0L
        var waiting = 100.0
        var cost = 50L
        val schedule = CleanupSchedule(clock = { clock }, pass = { _, _, timeout, aim ->
            assertEquals(250, aim)
            assertTrue(timeout.toMillis() > aim)
            clock += MILLISECONDS.toNanos(cost)
            CleanupPass(1, waiting, null)
        })
        fun next() = MILLISECONDS.convert(Duration.ofNanos(schedule.run(pool, null)))
        assertEquals(500L, next())
        cost = 200L
        assertEquals(2000L, next())
        for (pause in listOf(1000L, 400L, 200L, 200L)) {
            waiting++
            assertEquals(pause, next())
        }
        waiting--
        assertEquals(2000L, next())
        repeat(100) { assertTrue(schedule.startDelay() in 1_000_000_000L..5_000_000_000L) }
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
