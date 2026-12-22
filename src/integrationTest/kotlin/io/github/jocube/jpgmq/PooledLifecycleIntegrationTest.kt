package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class PooledLifecycleIntegrationTest {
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
