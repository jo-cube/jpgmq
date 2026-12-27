package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

internal class AutomaticCleanupTest : StorageFixture() {
    @Test fun `concurrent first and last handles start and join one worker per pool identity`() {
        class EqualPool : DataSource by source {
            override fun equals(other: Any?) = other is EqualPool
            override fun hashCode() = 0
        }
        val starts = AtomicInteger()
        val registry = CleanupRegistry(start = { starts.incrementAndGet(); Thread.startVirtualThread(it) })
        val pools = listOf(EqualPool(), EqualPool())
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val ready = CountDownLatch(64)
            val start = CountDownLatch(1)
            val opened = CountDownLatch(64)
            val close = CountDownLatch(1)
            val calls = List(64) { n ->
                tasks.submit {
                    ready.countDown()
                    start.pass()
                    val handle = registry.register(pools[n % 2])
                    opened.countDown()
                    close.pass()
                    handle.stop()
                    handle.await(System.nanoTime() + SECONDS.toNanos(3))
                }
            }
            ready.pass()
            start.countDown()
            opened.pass()
            val workers = pools.map { registry.current(it)!!.thread }
            close.countDown()
            calls.forEach { it.get(5, SECONDS) }
            assertEquals(2, starts.get())
            assertNotSame(workers.first(), workers.last())
            assertTrue(workers.none { it.isAlive })
            pools.forEach { assertNull(registry.current(it)) }
        }
    }

    @Test fun `consumer joins at subscription and maintenance takes over then hands back`() {
        val pool = Intercept(source)
        Consumer(pool, ConsumerConfig("g")).use { c ->
            assertNull(cleanup.current(pool))
            Publisher(pool).use {
                val worker = cleanup.current(pool)!!
                c.subscribe(topic)
                assertSame(worker, cleanup.current(pool))
                publish()
                due()
                Maintenance(pool).use {
                    eventually { scalar("SELECT write_segment FROM jpgmq.topics") == "1" }
                    assertSame(worker, cleanup.current(pool))
                }
                assertSame(worker, cleanup.current(pool))
            }
            assertNotNull(cleanup.current(pool))
        }
        assertNull(cleanup.current(pool))
        Consumer(pool, ConsumerConfig("g") { automaticCleanup = false }).use { c ->
            c.subscribe(topic)
            Publisher(pool, PublisherConfig { automaticCleanup = false }).use {
                assertNull(cleanup.current(pool))
                Publisher(pool).use { assertNotNull(cleanup.current(pool)) }
                assertNull(cleanup.current(pool))
            }
        }
    }

    @Test fun `close interrupts checkout while the caller holds the only connection`() {
        oneSlot(source) { connectionTimeout = 30000 }.use { pool ->
            pool.connection.use {
                val publisher = Publisher(pool)
                val worker = cleanup.current(pool)!!.thread
                try {
                    eventually { pool.hikariPoolMXBean.threadsAwaitingConnection == 1 }
                    publisher.close(Duration.ofSeconds(1))
                    assertFalse(worker.isAlive)
                    assertEquals(1, pool.hikariPoolMXBean.activeConnections)
                } finally {
                    pool.close()
                }
            }
        }
        source.assertReleased()
    }

    @Test fun `offline and exhausted checkouts stop even if a loan races the interrupt`() {
        for (late in listOf(false, true)) {
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val pool = object : Intercept(source) {
                override fun getConnection(): Connection {
                    entered.countDown()
                    try { release.pass() } catch (_: InterruptedException) {
                        if (late) return super.getConnection()
                    }
                    throw SQLException("offline")
                }
            }
            val handle = Maintenance(pool)
            val worker = cleanup.current(pool)!!.thread
            try {
                entered.pass()
                handle.close(Duration.ofSeconds(1))
                assertFalse(worker.isAlive)
                assertEquals(0, pool.calls.get())
                source.assertReleased()
            } finally {
                release.countDown()
                handle.close()
            }
        }
    }

    @ParameterizedTest @ValueSource(strings = ["flush", "publisher", "consumer", "maintenance"])
    fun `long waits saturate at the nanosecond limit`(kind: String) {
        val limit = Duration.ofMillis(Long.MAX_VALUE)
        when (kind) {
            "flush" -> Publisher(source).use { it.flush(limit) }
            "publisher" -> Publisher(source).use { it.close(limit) }
            "consumer" -> Consumer(source, ConsumerConfig("closing")).use { it.close(limit) }
            else -> Maintenance(source).use { it.close(limit) }
        }
    }

    @ParameterizedTest @ValueSource(strings = ["publisher", "consumer", "maintenance"])
    fun `interrupted default close restores the flag and a second close drains the worker`(kind: String) {
        val pool = Gate(source)
        val handle = when (kind) {
            "publisher" -> Publisher(pool)
            "consumer" -> Consumer(pool, ConsumerConfig("closing")).also { it.subscribe(topic) }
            else -> Maintenance(pool)
        }
        val worker = cleanup.current(pool)!!.thread
        try {
            pool.entered.pass()
            Thread.currentThread().interrupt()
            val failure = assertThrows(TimeoutException::class.java) { handle.close() }
            assertTrue(Thread.interrupted())
            assertInstanceOf(InterruptedException::class.java, failure.cause)
            assertTrue(failure.message!!.contains("Clear the interrupt"))
            assertTrue(worker.isAlive)
            val type = handle.javaClass
            assertFalse(InterruptedException::class.java in type.getMethod("close").exceptionTypes)
            assertTrue(InterruptedException::class.java in type.getMethod("close", Duration::class.java).exceptionTypes)
        } finally {
            Thread.interrupted()
            pool.proceed.countDown()
            handle.close()
        }
        assertFalse(worker.isAlive)
        source.assertReleased()
    }

    @Test fun `last close joins a borrowed pass before returning the pool`() {
        val pool = Gate(source)
        val publisher = Publisher(pool)
        val worker = cleanup.current(pool)!!.thread
        try {
            pool.entered.pass()
            assertThrows(TimeoutException::class.java) { publisher.close(ZERO) }
            assertTrue(worker.isAlive)
        } finally {
            pool.proceed.countDown()
            publisher.close()
        }
        source.assertReleased()
        assertFalse(worker.isAlive)
        assertNull(cleanup.current(pool))
        assertEquals(1, pool.calls.get())
    }

    @Test fun `failed start is isolated and an abandoned registration can be collected`() {
        val attempts = AtomicInteger()
        val registry = CleanupRegistry(start = {
            if (attempts.incrementAndGet() == 1) error("cannot start")
            Thread.startVirtualThread(it)
        })
        assertNull(automaticCleanup(source, registry))
        assertNull(registry.current(source))
        val handle = registry.register(source)
        val worker = registry.current(source)!!
        // Force the weak-reference transition without depending on GC timing.
        worker.clients.single().clear()
        assertTrue(worker.thread.join(Duration.ofSeconds(7)))
        assertNull(registry.current(source))
        java.lang.ref.Reference.reachabilityFence(handle)
    }

    @Test fun `one short lived application does no cleanup work`() {
        val pool = Intercept(source)
        Publisher(pool).use { Consumer(pool, ConsumerConfig("short")).use { it.subscribe(topic) } }
        assertEquals(0, pool.calls.get())
    }

    @Test fun `an unrelated topic created after startup gets compacted and expired`() {
        val other = db.dataSource()
        Publisher(source).use {
            topic = other.connection.use { c ->
                c.autoCommit = false
                Jpgmq.createTopic(c, TopicConfig("later", 1) {
                    cleanupPolicy = CleanupPolicy.COMPACT_DELETE
                    retention = Duration.ofMillis(1)
                    maxCompactionLag = Duration.ofMillis(1)
                }).also { c.commit() }
            }
            Publisher(other, PublisherConfig { automaticCleanup = false }).use { p ->
                p.publish(PublishRecord(topic, byteArrayOf(2), byteArrayOf(1)))
            }
            due()
            other.connection.use { watch ->
                watch.createStatement().use { s ->
                    s.execute("""
                        CREATE FUNCTION compacted() RETURNS trigger LANGUAGE plpgsql AS $$
                        BEGIN NOTIFY compacted; RETURN NEW; END $$;
                        CREATE TRIGGER compacted AFTER UPDATE OF expired_to ON jpgmq.floors
                            FOR EACH ROW WHEN (NEW.expired_to=1) EXECUTE FUNCTION compacted();
                        LISTEN compacted
                    """)
                    fun done() = s.executeQuery("SELECT expired_to=1 AND compacted_to=1 FROM jpgmq.floors")
                        .use { it.next() && it.getBoolean(1) }
                    if (!done()) {
                        watch.unwrap(org.postgresql.PGConnection::class.java).getNotifications(12000)
                        assertTrue(done())
                    }
                }
            }
        }
        source.assertReleased()
    }

    @Test fun `an unavailable database recovers and cleanup warnings cannot reach foreground work`() {
        val logs = mutableListOf<String>()
        val broken = object : DataSource by source {
            var offline = true
            override fun getConnection(): Connection {
                if (offline) throw SQLException("database\r\nunreachable", "08006")
                return source.connection
            }
        }
        val plan = CleanupSchedule(warn = { logs.add(it); error("broken backend") })
        repeat(2) { assertTrue(plan.run(broken, null) > 0) }
        assertEquals(1, logs.size)
        assertTrue(logs.single().startsWith("database unreachable (SQLSTATE 08006)"))
        broken.offline = false
        Publisher(broken).use { p ->
            p.publish(PublishRecord(topic, null))
            p.send(PublishRecord(topic, null)).get(2, SECONDS)
            due()
            plan.run(broken, null)
            consumer(broken).use { assertEquals(2, it.poll(ZERO).size) }
        }
        assertEquals("1", scalar("SELECT write_segment FROM jpgmq.topics"))
    }

    @Test fun `one loan and a short session survive a slow pass and a hung pass is cancelled`() {
        publish()
        due()
        oneSlot(source).use { pool ->
            val seen = CountDownLatch(1)
            val gate = CountDownLatch(1)
            val watched = object : Intercept(pool) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    if ("CALL jpgmq.maintain" in statement.toString()) {
                        seen.countDown()
                        gate.pass()
                    }
                    return statement.executeQuery()
                }
            }
            Consumer(watched, ConsumerConfig("single") {
                sessionTimeout = Duration.ofMillis(1500)
                autoOffsetReset = AutoOffsetReset.EARLIEST
            }).use { c ->
                c.subscribe(topic)
                c.commit(c.poll(ZERO))
                val member = scalar("SELECT member_id FROM jpgmq.members")
                try {
                    seen.pass()
                    eventually { pool.hikariPoolMXBean.threadsAwaitingConnection > 0 }
                } finally { gate.countDown() }
                c.poll(ZERO)
                assertEquals(member, scalar("SELECT member_id FROM jpgmq.members"))
            }
            db.execute("UPDATE jpgmq.cleanup_clock SET rest_until='-infinity'")
            source.connection.use { blocker ->
                blocker.autoCommit = false
                blocker.createStatement().use { it.execute("LOCK jpgmq.topics IN ACCESS EXCLUSIVE MODE") }
                val warnings = mutableListOf<String>()
                val plan = CleanupSchedule(timeout = Duration.ofMillis(250), warn = { warnings.add(it) })
                assertTrue(plan.run(pool, null) > 0)
                assertEquals(1, warnings.size)
                assertEquals(0, pool.hikariPoolMXBean.activeConnections)
                blocker.rollback()
                plan.run(pool, null)
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `missing rights back off once until the grant is retried`(partial: Boolean) {
        val role = db.name + "_publisher"
        val logs = mutableListOf<String>()
        var clock = 0L
        val plan = CleanupSchedule(clock = { clock }, warn = logs::add)
        val app = object : Intercept(source) {
            override fun getConnection(): Connection = super.getConnection().also { c ->
                c.createStatement().use { it.execute("SET ROLE $role") }
            }
        }
        db.executeAsAdmin("CREATE ROLE $role; GRANT $role TO ${db.name}")
        try {
            val grants = java.nio.file.Files.readString(java.nio.file.Path.of("docs/production.md"))
                .substringAfter("### Application role").substringAfter("```sql").substringBefore("```").replace("jpgmq_app", role)
            if (partial) {
                db.execute(grants)
                db.execute("REVOKE EXECUTE ON PROCEDURE jpgmq.maintain FROM $role")
            } else {
                db.execute("GRANT USAGE ON SCHEMA jpgmq TO $role")
            }
            publish()
            due()
            // Count attempts independently of the separate report request.
            db.execute("UPDATE jpgmq.cleanup_clock SET reported_at=now()")
            val delay = plan.run(app, null)
            assertTrue(delay >= SECONDS.toNanos(240))
            repeat(100) { plan.run(app, null) }
            assertEquals(1, app.calls.get())
            clock += delay
            val retry = plan.run(app, null)
            assertEquals(2, app.calls.get())
            assertEquals(2, logs.count { "automaticCleanup=false" in it })
            db.execute(grants)
            clock += retry
            plan.run(app, null)
            assertEquals("1", scalar("SELECT write_segment FROM jpgmq.topics"))
        } finally { db.executeAsAdmin("DROP OWNED BY $role; DROP ROLE $role") }
    }

    @Test fun `a new first handle during a final pass reuses the worker and the pool can close immediately`() {
        val pool = oneSlot(source)
        val gate = Gate(pool)
        val first = Maintenance(gate)
        val worker = cleanup.current(gate)!!
        try {
            gate.entered.pass()
            assertThrows(TimeoutException::class.java) { first.close(ZERO) }
            Publisher(gate).use {
                assertSame(worker, cleanup.current(gate))
                first.close()
                gate.proceed.countDown()
            }
            pool.close()
            assertFalse(worker.thread.isAlive)
            assertNull(cleanup.current(gate))
        } finally {
            gate.proceed.countDown()
            first.close()
            pool.close()
        }
    }

    @Test fun `a periodic diagnostic reports overdue work even if this worker never acquired the topic`() {
        publish()
        due()
        db.execute("UPDATE jpgmq.heads SET first_append=now()-interval '30 days' WHERE topic_id=${topic.id} AND first_append IS NOT NULL")
        val lines = mutableListOf<String>()
        val plans = List(10) { CleanupSchedule(warn = lines::add) }
        source.connection.use { lock ->
            lock.autoCommit = false
            lock.createStatement().use { it.execute("SELECT * FROM jpgmq.topics FOR UPDATE") }
            repeat(2) { n ->
                db.execute("UPDATE jpgmq.cleanup_clock SET looked_at=now()-interval '1 minute',reported_at=now()-interval '6 minutes'")
                plans.forEach { it.run(source, null) }
                db.execute("UPDATE jpgmq.cleanup_clock SET looked_at=now()-interval '1 minute'")
                plans.first().run(source, null)
                assertEquals(n + 1, lines.size)
                assertTrue(lines.last().contains("events") && lines.last().contains("no progress"))
            }
            lock.rollback()
        }
        plans.first().run(source, null)
        assertEquals("1", scalar("SELECT write_segment FROM jpgmq.topics"))
    }
}
