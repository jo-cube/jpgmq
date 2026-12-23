package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource

class PooledLifecycleIntegrationTest {
    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a close that throws after recycle never aborts the next transaction`(statusThrows: Boolean) {
        TestDatabase().use { db -> pool(db, 1).use { pool ->
            db.execute("CREATE TABLE marker (id int)")
            val failure = SQLException("after release")
            var closes = 0
            var aborts = 0
            var checks = 0
            lateinit var next: Connection
            val wrapped = object : DataSource by pool {
                override fun getConnection(): Connection {
                    val raw = pool.connection
                    val session = raw.unwrap(Connection::class.java)
                    return object : Connection by raw {
                        override fun close() {
                            raw.close()
                            if (++closes != 1) return
                            next = pool.connection
                            assertSame(session, next.unwrap(Connection::class.java))
                            next.autoCommit = false
                            next.createStatement().use { it.executeUpdate("INSERT INTO marker VALUES (1)") }
                            throw failure
                        }

                        override fun isClosed(): Boolean {
                            checks++
                            if (statusThrows) throw SQLException("status unavailable")
                            return false
                        }

                        override fun abort(executor: Executor) {
                            aborts++
                            session.abort(executor)
                        }
                    }
                }
            }
            val loan = ConnectionLoans(wrapped) {}.connection
            assertSame(failure, assertThrows(SQLException::class.java) { loan.close() })
            next.use {
                assertEquals(0, aborts)
                assertEquals(0, checks)
                assertEquals(2, closes)
                it.commit()
            }
            assertEquals(listOf("1"), db.query("SELECT id FROM marker"))
        } }
    }

    @Test fun `a closed session still needs its pool slot released after a failed close`() {
        TestDatabase().use { db -> pool(db, 1).use { pool ->
            val raw = pool.connection
            raw.use {
                val session = raw.unwrap(Connection::class.java)
                var attempts = 0
                val wrapped = object : DataSource by pool {
                    override fun getConnection(): Connection = object : Connection by raw {
                        override fun isClosed() = session.isClosed
                        override fun close() {
                            if (++attempts == 1) throw SQLException("before release")
                            raw.close()
                        }
                    }
                }
                val loans = ConnectionLoans(wrapped) {}
                loans.connection.use { loans.abort() }
                assertEquals(2, attempts)
                assertTrue(raw.isClosed)
                assertEquals(0, pool.hikariPoolMXBean.activeConnections)
            }
        } }
    }

    @Timeout(25)
    @ParameterizedTest
    @CsvSource("true,false", "false,false", "true,true", "false,true")
    fun `unsupported abort after commit preserves the reply and releases the slot`(publishing: Boolean, lost: Boolean) {
        TestDatabase().use { db -> pool(db, 1).use { pool ->
            Jpgmq.initialize(db.dataSource()) // Flyway can borrow two connections during startup.
            val topic = topic(pool)
            val record = PublishRecord(byteArrayOf(7), partition = 0)
            val parent = Job()
            val uncaught = AtomicReference<Throwable>()
            val scope = CoroutineScope(parent + CoroutineExceptionHandler { _, error -> uncaught.set(error) })
            val selected = CountDownLatch(1)
            val attempts = AtomicInteger()
            val armed = AtomicBoolean(publishing)
            val wrapped = object : DataSource by pool {
                override fun getConnection(): Connection {
                    val raw = pool.connection
                    if (!armed.compareAndSet(true, false)) return raw
                    return object : Connection by raw {
                        override fun commit() {
                            raw.commit()
                            parent.cancel()
                            check(selected.await(5, TimeUnit.SECONDS))
                            if (lost) throw SQLException("lost reply", "08006")
                        }

                        override fun abort(executor: Executor) {
                            attempts.incrementAndGet()
                            selected.countDown()
                            throw AbstractMethodError("unsupported abort")
                        }
                    }
                }
            }
            try {
                if (publishing) {
                    val client = AsyncPublisher(wrapped, topic, AsyncPublisherConfig(maxBatchRecords = 1), scope)
                    val pending = runBlocking { client.submit(record) }
                    if (lost) {
                        val error = assertThrows(PublicationException::class.java) { runBlocking { pending.await() } }
                        assertEquals(PublicationOutcome.UNKNOWN, error.outcome)
                        assertEquals("08006", assertInstanceOf(SQLException::class.java, error.cause?.cause).sqlState)
                    } else assertEquals(PublishedRecord(topic.id, 0, 0), runBlocking { pending.await() })
                    assertEquals(listOf("0"), db.query("SELECT record_offset FROM jpgmq.topic_${topic.id}"))
                } else {
                    Publisher(pool, topic).publish(record)
                    val client = Consumer(wrapped, topic, GroupConfig("worker", InitialOffset.EARLIEST), scope)
                    val batch = client.poll(wait = Duration.ZERO)
                    armed.set(true)
                    if (lost) {
                        val error = assertThrows(ConsumerCommitException::class.java) { client.commit(batch) }
                        assertEquals(ConsumerCommitOutcome.UNKNOWN, error.outcome)
                        assertEquals("08006", (error.cause as SQLException).sqlState)
                    } else client.commit(batch)
                    assertEquals(!lost, batch.committed)
                    assertEquals(listOf("1"), db.query("SELECT next_offset FROM jpgmq.group_assignments WHERE partition_id=0"))
                    val cleanup = assertThrows(ConsumerFailedException::class.java) { client.close() }
                    assertInstanceOf(AbstractMethodError::class.java, cleanup.cause)
                    assertEquals(listOf("0"), db.query("SELECT count(*) FROM jpgmq.group_members"))
                }
            } finally {
                runBlocking { withTimeout(5000) { parent.cancelAndJoin() } }
            }
            assertNull(uncaught.get())
            assertEquals(2, attempts.get())
            assertEquals(0, pool.hikariPoolMXBean.activeConnections)
        } }
    }

    @Test fun `maintenance discards the session when a wrapper consistently rejects abort`() {
        TestDatabase().use { database -> pool(database, 1).use { pool ->
            val attempts = AtomicInteger()
            val refusing = object : DataSource by pool {
                override fun getConnection(): Connection = object : Connection by pool.connection {
                    override fun abort(executor: Executor) {
                        attempts.incrementAndGet()
                        throw SQLException("unsupported abort", "0A000")
                    }
                }
            }
            val connections = MaintenanceConnections(refusing) { true }
            val target = connections.source().connection.use { loan ->
                val physical = loan.unwrap(Connection::class.java)
                Executors.newSingleThreadExecutor().use { workers ->
                    workers.submit { connections.abort() }.get(5, TimeUnit.SECONDS)
                }
                assertEquals(1, attempts.get())
                assertFalse(physical.isClosed)
                assertEquals(1, pool.hikariPoolMXBean.activeConnections)
                physical
            }
            assertEquals(2, attempts.get())
            assertTrue(target.isClosed)
            pool.connection.use { next ->
                assertNotSame(target, next.unwrap(Connection::class.java))
                next.createStatement().use { statement ->
                    statement.executeQuery("SHOW statement_timeout").use { rows ->
                        assertTrue(rows.next())
                        assertEquals("0", rows.getString(1))
                    }
                }
            }
            assertEquals(0, pool.hikariPoolMXBean.activeConnections)
        } }
    }

    @Test fun `pool exhaustion rejects accepted publication explicitly and fresh lifecycles recover`() = runBlocking<Unit> {
        TestDatabase().use { database -> pool(database,2).use { source ->
            Jpgmq.initialize(source)
            val topic=topic(source)
            val held=List(2) { source.connection }
            val publisher=AsyncPublisher(source,topic)
            try {
                val pending=publisher.submit(PublishRecord(byteArrayOf(1),partition=0))
                val failure=assertThrows(PublicationException::class.java) { runBlocking { pending.await() } }
                assertEquals(PublicationOutcome.NOT_COMMITTED,failure.outcome)
            } finally { publisher.abort();held.forEach(Connection::close) }
            AsyncPublisher(source,topic).use { recovered ->
                val result=recovered.submit(PublishRecord(byteArrayOf(2),partition=0));recovered.flush();assertEquals(0L,result.await().offset)
            }
            Consumer(source,topic,GroupConfig("pooled",InitialOffset.EARLIEST)).use { consumer ->
                val batch=consumer.poll(wait=Duration.ZERO);assertEquals(1,batch.records.size);consumer.commit(batch)
            }
            assertEquals(0,source.hikariPoolMXBean.activeConnections)
            assertFalse(source.isClosed)
        } }
    }

    @Test fun `canceled pooled publishing returns authority and backend loss is replaced without losing progress`() {
        TestDatabase().use { database -> pool(database,4).use { source ->
            Jpgmq.initialize(source);val topic=topic(source)
            val blocked=CountDownLatch(1)
            source.connection.use { gate ->
                gate.autoCommit=false
                gate.createStatement().use { it.execute("SELECT 1 FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} AND partition_id=0 FOR UPDATE") }
                val observed=object : javax.sql.DataSource by source {
                    override fun getConnection(): Connection = source.connection.also { blocked.countDown() }
                }
                val publisher=AsyncPublisher(observed,topic)
                val pending=runBlocking { publisher.submit(PublishRecord(byteArrayOf(1),partition=0)) }
                assertTrue(blocked.await(5,TimeUnit.SECONDS))
                val blocker=gate.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next();rows.getInt(1) } }
                val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(5)
                while(database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $blocker=ANY(pg_blocking_pids(pid))").single()=="0") {
                    check(System.nanoTime()<deadline) { "Publisher never reached the database lock wait" }
                    Thread.yield()
                }
                runBlocking { publisher.abort() }
                assertTrue(pending.isCompleted)
                val failure=assertThrows(PublicationException::class.java) { runBlocking { pending.await() } }
                assertEquals(PublicationOutcome.NOT_COMMITTED,failure.outcome)
                gate.rollback()
            }
            assertEquals(0L,Publisher(source,topic).publish(PublishRecord(byteArrayOf(2),partition=0)).offset)
            val broken=source.connection
            val pid=broken.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next();rows.getInt(1) } }
            database.execute("SELECT pg_terminate_backend($pid)") // Own-role termination needs no superuser.
            assertThrows(SQLException::class.java) { broken.createStatement().use { it.execute("SELECT 1") } }
            broken.close()
            assertEquals(1L,Publisher(source,topic).publish(PublishRecord(byteArrayOf(3),partition=0)).offset)
            Consumer(source,topic,GroupConfig("recovered",InitialOffset.EARLIEST)).use { consumer ->
                val batch=consumer.poll(wait=Duration.ZERO);assertEquals(listOf(0L,1L),batch.records.map { it.offset });consumer.commit(batch)
            }
            val reused=List(4) { source.connection }
            try { reused.forEach { connection ->
                assertTrue(connection.autoCommit)
                assertEquals(Connection.TRANSACTION_READ_COMMITTED,connection.transactionIsolation)
                connection.createStatement().use { it.executeQuery("SHOW transaction_timeout").use { rows -> rows.next();assertEquals("0",rows.getString(1)) } }
            } } finally { reused.forEach(Connection::close) }
            assertEquals(0,source.hikariPoolMXBean.activeConnections)
        } }
    }

    private fun pool(database: TestDatabase,size: Int)=HikariDataSource(HikariConfig().apply {
        dataSource=database.dataSource();maximumPoolSize=size;minimumIdle=size;connectionTimeout=250;validationTimeout=250
    })
    private fun topic(source: HikariDataSource)=source.connection.use { connection ->
        connection.autoCommit=false
        Jpgmq.createTopic(connection,TopicConfig("pooled",2)).also { connection.commit() }
    }
}
