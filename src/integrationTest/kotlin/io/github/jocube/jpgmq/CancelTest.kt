package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.MILLISECONDS
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import javax.sql.DataSource

internal class CancelTest : StorageFixture() {
    private val record get() = PublishRecord(topic, keyFor(0), null, partition = if (topic.compacted) null else 0)
    private val config = PublisherConfig { requestTimeout = Duration.ofMillis(400) }

    private fun blocked(action: () -> Unit) {
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM jpgmq.heads FOR UPDATE") }
            try { action() } finally { gate.rollback() }
        }
    }

    @Test fun `simultaneous distant cancellations stay within the pool and never store later`() {
        val size = 16
        topic = create(TopicConfig("wide", size))
        FaultProxy(db.port).use { proxy ->
            val driver = db.proxied(proxy.port) as PGSimpleDataSource
            driver.socketTimeout = 10
            oneSlot(driver) { maximumPoolSize = size; minimumIdle = size }.use { pool ->
                eventually { pool.hikariPoolMXBean.idleConnections == size }
                // Just opening 16 serial cancel connections would take over two seconds.
                proxy.delayMillis = 140
                val results = mutableListOf<WriteOutcome>()
                val sessions = mutableListOf<Int>()
                Publisher(pool, config).use { p ->
                    blocked {
                        Executors.newVirtualThreadPerTaskExecutor().use { workers ->
                            repeat(2) {
                                val wave = List(size) { partition ->
                                    workers.submit<WriteOutcome> {
                                        val message = PublishRecord(topic, null, null, partition = partition)
                                        assertThrows(PublicationException::class.java) { p.publish(message) }.outcome
                                    }
                                }
                                do {
                                    sessions.add(scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='mixed'").toInt())
                                } while (wave.any { !it.isDone })
                                results.addAll(wave.map { it.get() })
                            }
                        }
                    }
                }
                eventually { scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='mixed' AND state='active'") == "0" }
                val stored = scalar("SELECT count(*) FROM jpgmq.messages_wide")
                println("Peak sessions ${sessions.max()}, ${results.groupingBy { it }.eachCount()}, stored $stored")
                assertEquals(size, sessions.max())
                assertEquals(setOf(WriteOutcome.NOT_COMMITTED), results.toSet())
                assertEquals("0", stored)
            }
        }
    }

    @Test fun `a silent cancel cannot delay another pool`() {
        FaultProxy(db.port).use { proxy ->
            oneSlot(db.proxied(proxy.port)).use { pool ->
                Publisher(pool, config).use { far ->
                    pool.connection.close()
                    proxy.dropReplies = true
                    proxy.silent = true
                    val pending = far.send(PublishRecord(topic, null, null, partition = 1))
                    try {
                        proxy.newSocket.pass()
                        Publisher(source, config).use { near ->
                            blocked {
                                val failure = assertThrows(ExecutionException::class.java) { near.send(record).get(2, SECONDS) }
                                assertEquals("57014", (failure.cause as PublicationException).sqlState)
                                assertFalse(pending.isDone)
                            }
                        }
                    } finally { proxy.resume.countDown() }
                    val failure = assertThrows(ExecutionException::class.java) { pending.get(4, SECONDS) }
                    assertEquals(WriteOutcome.UNKNOWN, (failure.cause as PublicationException).outcome)
                }
            }
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `a pool can hide all driver statement types`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        val pool = object : DataSource by source {
            override fun getConnection(): Connection {
                val c = source.connection
                return object : Connection by c {
                    override fun prepareStatement(sql: String): PreparedStatement {
                        val s = c.prepareStatement(sql)
                        return object : PreparedStatement by s {
                            override fun isWrapperFor(iface: Class<*>) = false
                            override fun <T> unwrap(iface: Class<T>): T = throw SQLException("Opaque statement")
                        }
                    }
                }
            }
        }
        Publisher(pool, config).use { p ->
            p.publish(record)
            blocked {
                val failure = assertThrows(PublicationException::class.java) { p.publish(record) }
                assertEquals("57014", failure.sqlState)
            }
        }
        consumer(pool).use { c ->
            val batch = c.poll(Duration.ZERO)
            assertEquals(0L, batch.single().offset)
            c.commit(batch)
        }
    }

    @Test fun `a cancel paused just before reaching the driver settles before statement reuse`() {
        source.connection.use { raw ->
            val sql = "SELECT pg_sleep(?)"
            raw.prepareStatement(sql).use { cached ->
                repeat(24) {
                    val cancelling = CountDownLatch(1)
                    val release = CountDownLatch(1)
                    val finished = CountDownLatch(1)
                    val statement = object : PreparedStatement by cached {
                        override fun close() = Unit
                        override fun executeQuery(): ResultSet {
                            val rows = cached.executeQuery()
                            // The driver is done. Pause the pool's cancel before it reaches the driver.
                            assertTrue(cancelling.await(1, SECONDS), "No JDBC cancel")
                            return rows
                        }
                        override fun cancel() {
                            cancelling.countDown()
                            try {
                                release.pass()
                                cached.cancel()
                            } finally { finished.countDown() }
                        }
                    }
                    val loan = object : Connection by raw {
                        override fun prepareStatement(sql: String) = statement
                        override fun close() = Unit
                    }
                    val pool = object : DataSource by source { override fun getConnection() = loan }
                    val timed = TimedSource(pool, Duration.ofMillis(5))
                    val first = FutureTask {
                        timed.connection.use { c ->
                            c.prepareStatement(sql).use { s ->
                                s.setDouble(1, 0.0)
                                s.executeQuery().close()
                            }
                        }
                    }
                    Thread.startVirtualThread(first)
                    try {
                        assertTrue(cancelling.await(2, SECONDS), "No JDBC cancel")
                        assertThrows(TimeoutException::class.java) { first.get(20, MILLISECONDS) }
                    } finally { release.countDown() }
                    first.get(2, SECONDS)
                    assertEquals(0L, finished.count)
                    pool.connection.use { c ->
                        c.prepareStatement(sql).use { s ->
                            assertSame(statement, s)
                            s.setDouble(1, 0.01)
                            s.executeQuery().close()
                        }
                    }
                }
            }
        }
    }
}
