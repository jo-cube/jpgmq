package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.postgresql.PGConnection
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class RequestTimeoutTest : StorageFixture() {
    private val timeout = Duration.ofMillis(200)
    private val record get() = PublishRecord(topic, null, null, partition = 0)

    private fun DataSource.pid() = connection.use { it.unwrap(PGConnection::class.java).backendPID }

    private fun locked(table: String, action: () -> Unit) {
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM jpgmq.$table WHERE partition_id=0 FOR UPDATE") }
            try { action() } finally { gate.rollback() }
        }
    }

    private fun checkSession(pool: DataSource, pid: Int) {
        // Observe through the same loan. Only it and the lock holder should
        // be clients. PostgreSQL can also have background workers here.
        pool.connection.use { connection ->
            assertEquals(pid, connection.unwrap(PGConnection::class.java).backendPID)
            connection.createStatement().use { statement ->
                statement.executeQuery("""
                    SELECT count(*), array_agg(pid) FROM pg_stat_activity
                    WHERE datname=current_database() AND backend_type='client backend'
                """).use { rows ->
                    assertTrue(rows.next())
                    assertEquals(2, rows.getInt(1), "Client sessions ${rows.getString(2)}")
                }
            }
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `repeated head timeouts reject on the same session without late writes`(send: Boolean) {
        oneSlot(source).use { pool ->
            val pid = pool.pid()
            Publisher(pool, PublisherConfig { requestTimeout = timeout }).use { p ->
                locked("heads") {
                    repeat(4) {
                        val failure = if (send) {
                            assertThrows(ExecutionException::class.java) { p.send(record).get(4, SECONDS) }.cause as PublicationException
                        } else assertThrows(PublicationException::class.java) { p.publish(record) }
                        assertEquals(WriteOutcome.NOT_COMMITTED, failure.outcome)
                        assertEquals("57014", failure.sqlState)
                        assertTrue("200 ms" in failure.message!! && "requestTimeout" in failure.message!!, failure.message)
                        assertTrue("events" in failure.message!! && "partition" in failure.message!!, failure.message)
                        checkSession(pool, pid)
                    }
                }
                assertEquals(0L, p.publish(record).offset)
            }
            assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
        }
    }

    @Test fun `poll restores the same pooled session even after cancellation and a lost reply`() {
        db.executeAsAdmin("ALTER ROLE ${db.name} SET enable_bitmapscan=off")
        oneSlot(source) { isAutoCommit = false }.use { pool ->
            val pid = pool.pid()
            fun returned() = pool.connection.use { c ->
                assertEquals(pid, c.unwrap(PGConnection::class.java).backendPID)
                assertFalse(c.autoCommit)
                assertEquals("on", c.strings("SHOW enable_seqscan").single())
                assertEquals("off", c.strings("SHOW enable_bitmapscan").single())
            }
            val probe = object : Intercept(pool) {
                var lose = false
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    val rows = statement.executeQuery()
                    if (lose && "WITH me AS" in statement.toString()) throw SQLException("Lost page", "08006")
                    return rows
                }
            }
            Consumer(probe, ConsumerConfig("local") {
                requestTimeout = timeout
                automaticCleanup = false
            }).use { reader ->
                reader.subscribe(topic)
                assertTrue(reader.poll(Duration.ZERO).isEmpty())
                returned()
                source.connection.use { gate ->
                    gate.autoCommit = false
                    gate.createStatement().use { it.execute("LOCK jpgmq.log_${topic.id} IN ACCESS EXCLUSIVE MODE") }
                    try {
                        assertEquals("57014", assertThrows(SQLException::class.java) { reader.poll(Duration.ZERO) }.sqlState)
                    } finally { gate.rollback() }
                }
                returned()
                publish()
                probe.lose = true
                assertEquals("08006", assertThrows(SQLException::class.java) { reader.poll(Duration.ZERO) }.sqlState)
                returned()
                probe.lose = false
                assertEquals(0L, reader.poll(Duration.ZERO).single().offset)
                returned()
            }
        }
    }

    @Test fun `commit and restart preserve planner settings inside blocks and on the next loan`() {
        publish()
        oneSlot(source) { isAutoCommit = false; connectionInitSql = "SET enable_bitmapscan=off" }.use { pool ->
            val pid = pool.pid()
            fun checkSettings(c: Connection) {
                assertEquals("$pid/on/off", c.strings("""
                    SELECT pg_backend_pid()||'/'||current_setting('enable_seqscan')||'/'||current_setting('enable_bitmapscan')
                """).single())
            }
            consumer(pool).use { reader ->
                val batch = reader.poll(Duration.ZERO)
                reader.commit(batch, ::checkSettings)
                pool.connection.use(::checkSettings)
                reader.seekToBeginning(reader.assignment(), ::checkSettings)
                pool.connection.use(::checkSettings)
                reader.beginningOffsets(reader.assignment())
                pool.connection.use(::checkSettings)
                reader.commit(reader.poll(Duration.ZERO))
                pool.connection.use(::checkSettings)
            }
        }
    }

    @Test fun `cancellation during planner setup rejects the write but a late cancellation needs a fence`() {
        publish()
        db.execute("""
            CREATE FUNCTION cancel_setup() RETURNS void LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'cancelled' USING ERRCODE='57014'; END $$
        """)
        val probe = object : DataSource by source {
            var cancelSetup = true
            override fun getConnection(): Connection {
                val raw = source.connection
                return object : Connection by raw {
                    override fun prepareStatement(sql: String): PreparedStatement {
                        if ("FROM held h,valid v" !in sql) return raw.prepareStatement(sql)
                        if (cancelSetup) return raw.prepareStatement(sql.replace(INDEXED_PLAN, "SELECT cancel_setup();"))
                        val s = raw.prepareStatement(sql)
                        return object : PreparedStatement by s {
                            override fun getMoreResults(): Boolean = throw SQLException("Late cancellation", "57014")
                        }
                    }
                }
            }
        }
        consumer(probe).use { reader ->
            val first = reader.poll(Duration.ZERO)
            val rejected = assertThrows(CommitException::class.java) { reader.commit(first) }
            assertEquals(WriteOutcome.NOT_COMMITTED, rejected.outcome)
            assertEquals("57014", rejected.sqlState)
            fun state() = scalar("SELECT generation||'/'||position FROM jpgmq.assignments WHERE partition_id=0")
            assertEquals("1/0", state())
            probe.cancelSetup = false
            reader.commit(reader.poll(Duration.ZERO))
            assertEquals("2/1", state())
        }
    }

    @Test fun `an earlier server cancellation is not a request timeout`() {
        oneSlot(source) { connectionInitSql = "SET statement_timeout = '100ms'" }.use { pool ->
            Publisher(pool, PublisherConfig { automaticCleanup = false }).use { p ->
                locked("heads") {
                    val failure = assertThrows(PublicationException::class.java) { p.publish(record) }
                    assertEquals("57014", failure.sqlState)
                    assertFalse("requestTimeout" in failure.message!!)
                }
            }
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `cancelled acknowledgements replay without attempting a fence behind the same lock`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        publish()
        oneSlot(source).use { pool ->
            val pid = pool.pid()
            Consumer(pool, ConsumerConfig("blocked") {
                requestTimeout = timeout
                autoOffsetReset = AutoOffsetReset.EARLIEST
            }).use { c ->
                c.subscribe(topic)
                var batch = c.poll(Duration.ZERO)
                locked("assignments") {
                    repeat(4) {
                        assertEquals(0L, batch.single().offset)
                        val failure = assertThrows(CommitException::class.java) { c.commit(batch) }
                        assertEquals(WriteOutcome.NOT_COMMITTED, failure.outcome)
                        assertEquals("57014", failure.sqlState)
                        assertTrue("requestTimeout" in failure.message!!, failure.message)
                        checkSession(pool, pid)
                        batch = c.poll(Duration.ZERO)
                    }
                }
                assertEquals("0", scalar("SELECT position FROM jpgmq.assignments WHERE partition_id=0"))
                c.commit(batch)
            }
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `blocked join and cleanup release their loan on cancellation`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        oneSlot(source).use { pool ->
            val pid = pool.pid()
            source.connection.use { gate ->
                gate.autoCommit = false
                gate.createStatement().use { it.execute("LOCK jpgmq.members, jpgmq.topics IN ACCESS EXCLUSIVE MODE") }
                try {
                    val group = Membership(pool, ConsumerConfig("join") { requestTimeout = timeout }, listOf(topic))
                    assertEquals("57014", assertThrows(SQLException::class.java) { group.join() }.sqlState)
                    assertEquals("57014", assertThrows(SQLException::class.java) { maintain(pool, requestTimeout = timeout) }.sqlState)
                    checkSession(pool, pid)
                } finally { gate.rollback() }
            }
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `a cancelled fence leaves the original outcome unresolved until poll`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        publish()
        oneSlot(source).use { pool ->
            val faults = LostReplies(pool)
            Consumer(faults, ConsumerConfig("lost") {
                autoOffsetReset = AutoOffsetReset.EARLIEST
                requestTimeout = timeout
            }).use { c ->
                c.subscribe(topic)
                val batch = c.poll(Duration.ZERO)
                source.connection.use { gate ->
                    gate.autoCommit = false
                    faults.loseWrite = true
                    faults.beforeRecovery = {
                        gate.createStatement().use { it.execute("SELECT FROM jpgmq.assignments FOR UPDATE") }
                    }
                    try {
                        val error = assertThrows(CommitException::class.java) { c.commit(batch) }
                        assertEquals(WriteOutcome.UNKNOWN, error.outcome)
                        assertEquals("57014", error.sqlState)
                    } finally { gate.rollback() }
                }
                faults.beforeRecovery = {}
                assertTrue(c.poll(Duration.ZERO).isEmpty())
            }
        }
    }

    @Test fun `cancellation racing a stored reply does not cancel the next borrower`() {
        FaultProxy(db.port).use { proxy ->
            oneSlot(db.proxied(proxy.port)).use { pool ->
                val pid = pool.pid()
                Publisher(pool, PublisherConfig { requestTimeout = timeout }).use { p ->
                    proxy.holdUntilCancel = true
                    assertEquals(0L, p.publish(record).offset)
                    assertEquals(pid, pool.pid())
                    pool.connection.use { it.createStatement().use { s -> s.execute("SELECT pg_sleep(0.3)") } }
                }
            }
        }
    }

    @Test fun `silence after storage allows cancellation time then reports unknown`() {
        FaultProxy(db.port).use { proxy ->
            oneSlot(db.proxied(proxy.port)).use { pool ->
                Publisher(pool, PublisherConfig { requestTimeout = timeout }).use { p ->
                    p.publish(record)
                    proxy.dropReplies = true
                    val start = System.nanoTime()
                    val failure = assertThrows(ExecutionException::class.java) { p.send(record).get(4, SECONDS) }
                    assertEquals(WriteOutcome.UNKNOWN, (failure.cause as PublicationException).outcome)
                    assertTrue(System.nanoTime() - start >= 2 * timeout.toNanos())
                    assertEquals("2", scalar("SELECT count(*) FROM jpgmq.messages_events"))
                }
            }
        }
    }
}
