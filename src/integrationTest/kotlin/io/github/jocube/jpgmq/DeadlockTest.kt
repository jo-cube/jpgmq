package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class DeadlockTest {
    @Test fun `teardown detects even a swallowed deadlock`() {
        val error = assertThrows(AssertionError::class.java) {
            TestDatabase().use { db ->
                val source = db.dataSource()
                val held = CyclicBarrier(2)
                Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                    List(2) { first ->
                        tasks.submit {
                            try {
                                source.transaction { c ->
                                    c.createStatement().use {
                                        it.execute("SELECT pg_advisory_xact_lock($first)")
                                        held.await(5, SECONDS)
                                        it.execute("SELECT pg_advisory_xact_lock(${1 - first})")
                                    }
                                }
                            } catch (e: SQLException) {
                                if (e.sqlState != "40P01") throw e
                            }
                        }
                    }.forEach { it.get(10, SECONDS) }
                }
            }
        }
        assertTrue("PostgreSQL deadlocks" in error.message!!, error.message)
    }
}
