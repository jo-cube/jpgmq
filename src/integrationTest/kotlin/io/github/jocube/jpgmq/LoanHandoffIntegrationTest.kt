package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import org.postgresql.PGConnection
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executor
import java.util.concurrent.Executors
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.concurrent.locks.Condition
import java.util.concurrent.locks.LockSupport
import javax.sql.DataSource

@Timeout(40)
class LoanHandoffIntegrationTest {
    enum class Path(val target: String, val table: String) {
        PUBLISHER("SELECT active_window FROM jpgmq.topics", "partition_offsets"),
        PARENT("SELECT active_window FROM jpgmq.topics", "partition_offsets"),
        CONSUMER("UPDATE jpgmq.group_assignments a SET next_offset = requested", "group_assignments"),
        MAINTENANCE("UPDATE jpgmq.maintenance_topics SET owner_id=?", "maintenance_topics"),
    }

    private enum class Order { CANCEL, RETURN, REUSE, BLOCKED, FAILED_ABORT, ACK, LOST }

    @ParameterizedTest @EnumSource
    fun `admitted abort finishes before pool close`(path: Path) = exercise(path, Order.CANCEL)

    @ParameterizedTest @EnumSource
    fun `stop after recycle cannot target the next borrower`(path: Path) = exercise(path, Order.RETURN)

    @ParameterizedTest @EnumSource(names = ["PUBLISHER", "CONSUMER", "MAINTENANCE"])
    fun `ordinary return reuses the same physical connection`(path: Path) = exercise(path, Order.REUSE)

    @ParameterizedTest @EnumSource(names = ["PUBLISHER", "CONSUMER", "MAINTENANCE"])
    fun `stop cancels a real PostgreSQL lock wait`(path: Path) = exercise(path, Order.BLOCKED)

    @ParameterizedTest @EnumSource(names = ["PUBLISHER", "CONSUMER", "MAINTENANCE"])
    fun `failed abort leaves disposal to the owner`(path: Path) = exercise(path, Order.FAILED_ABORT)

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `aborted loan preserves acknowledged publication`(pooled: Boolean) = exercise(Path.PUBLISHER, Order.ACK, pooled)

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `aborted loan preserves lost commit reply`(pooled: Boolean) = exercise(Path.PUBLISHER, Order.LOST, pooled)

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `aborted loan preserves acknowledged group commit`(pooled: Boolean) = exercise(Path.CONSUMER, Order.ACK, pooled)

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `aborted loan preserves lost group commit reply`(pooled: Boolean) = exercise(Path.CONSUMER, Order.LOST, pooled)

    private fun exercise(path: Path, order: Order, pooled: Boolean = true) {
        TestDatabase().use { db ->
            val source = db.dataSource()
            Jpgmq.initialize(source)
            source.connection.use { observer ->
                val topic = observer.run {
                    createStatement().use { it.execute("CREATE TABLE marker (id int PRIMARY KEY)") }
                    autoCommit = false
                    Jpgmq.createTopic(this, TopicConfig("handoff", 1)).also { commit(); autoCommit = true }
                }
                val gates = Gates(path, order)
                val driver = object : DataSource by source {
                    override fun getConnection(): Connection = Physical(source.connection, gates)
                }
                val pool = if (pooled) HikariDataSource(HikariConfig().apply {
                    dataSource = driver
                    maximumPoolSize = 1
                    minimumIdle = 1
                    connectionTimeout = 5000
                }) else null
                pool.use {
                    val loans = pool ?: driver
                    Trial(topic, observer, source, loans, gates).run()
                    loans.connection.use { next ->
                        assertTrue(next.autoCommit)
                        assertEquals("1", next.one("SELECT 1"))
                        assertEquals("0", next.one("SHOW statement_timeout"))
                    }
                    if (pool != null) assertEquals(0, pool.hikariPoolMXBean.activeConnections)
                }
            }
        }
    }

    // Below Hikari, after the proxy has selected its delegate. Preserve the real executor.
    private class Physical(private val pg: Connection, private val gates: Gates) : Connection by pg {
        val pid = (pg as PGConnection).backendPID

        override fun abort(executor: Executor) {
            if (this !== gates.target.get()) return pg.abort(executor)
            val call = gates.calls.incrementAndGet()
            gates.selected.countDown()
            if (gates.order == Order.CANCEL) gates.allowAbort.awaitGate()
            if (gates.order == Order.FAILED_ABORT && call == 1) throw SQLException("abort rejected", "HY000")
            pg.abort(executor)
            gates.aborted.countDown()
        }
    }

    private class Gates(val path: Path, val order: Order) {
        val target = AtomicReference<Physical>()
        val identified = CountDownLatch(1)
        val committed = CountDownLatch(1)
        val reply = CountDownLatch(1)
        val returning = CountDownLatch(1)
        val selected = CountDownLatch(1)
        val allowAbort = CountDownLatch(1)
        val aborted = CountDownLatch(1)
        val closing = CountDownLatch(1)
        val recycled = CountDownLatch(1)
        val resume = CountDownLatch(1)
        val calls = AtomicInteger()
        val attempts = AtomicInteger()
        val closes = AtomicInteger()
        val closeFailures = CopyOnWriteArrayList<Pair<Int, String?>>()
        val wrongCloser = AtomicBoolean()
        val overtookAbort = AtomicBoolean()
        val restored = AtomicBoolean()
        lateinit var owner: Thread
        lateinit var xid: String

        fun wrap(raw: Connection): Connection = object : Connection by raw {
            private var watched = false

            override fun prepareStatement(sql: String): PreparedStatement {
                if (sql.startsWith(path.target) && target.compareAndSet(null, raw.physical())) {
                    owner = Thread.currentThread()
                    watched = true
                    identified.countDown()
                }
                if (watched && sql.startsWith("SELECT set_config('statement_timeout',?")) restored.set(true)
                return raw.prepareStatement(sql)
            }

            override fun commit() {
                if (!watched) return raw.commit()
                xid = raw.one("SELECT pg_current_xact_id()")
                raw.commit()
                committed.countDown()
                reply.awaitGate()
                returning.countDown()
                if (order == Order.LOST) throw SQLException("commit reply lost", "08006")
            }

            override fun abort(executor: Executor) {
                if (watched) attempts.incrementAndGet()
                raw.abort(executor)
            }

            override fun close() {
                if (!watched) return raw.close()
                if (Thread.currentThread() !== owner) wrongCloser.set(true)
                if (aborted.count != 0L) overtookAbort.set(true)
                val attempt = closes.incrementAndGet()
                closing.countDown()
                try { raw.close() } catch (error: SQLException) {
                    closeFailures.add(attempt to error.sqlState)
                    throw error
                } finally {
                    recycled.countDown()
                    if (order == Order.RETURN || order == Order.REUSE) resume.awaitGate()
                }
            }
        }

        fun release() {
            reply.countDown()
            allowAbort.countDown()
            resume.countDown()
        }
    }

    private class Trial(
        val topic: Topic, val observer: Connection, val startup: DataSource, val loans: DataSource, val gates: Gates,
    ) {
        private val path = gates.path
        private val order = gates.order
        private val observed = object : DataSource by loans {
            override fun getConnection(): Connection = gates.wrap(loans.connection)
        }
        private val parent = Job()
        private val scope = CoroutineScope(parent)
        private val tasks = Executors.newCachedThreadPool()
        private val record = PublishRecord(byteArrayOf(0, -1, 42), partition = 0)
        private val receipt = PublishedRecord(topic.id, 0, 0)
        private var publisher: AsyncPublisher? = null
        private var pending: PendingPublication? = null
        private var consumer: Consumer? = null
        private var commit: Future<*>? = null
        private var maintenance: Maintenance? = null
        private var stopping: Future<*>? = null
        private val closer = AtomicReference<Thread>()

        private fun start() {
            if (path == Path.CONSUMER || path == Path.MAINTENANCE) {
                assertEquals(receipt, Publisher(loans, topic).publish(record))
            }
            when (path) {
                Path.CONSUMER -> {
                    val client = Consumer(observed, topic, GroupConfig("reader", InitialOffset.EARLIEST), scope)
                    consumer = client
                    val batch = client.poll(wait = Duration.ZERO)
                    assertArrayEquals(record.value, batch.records.single().value)
                    assertEquals(mapOf(0 to 1L), batch.nextOffsets)
                    lock()
                    commit = tasks.submit { client.commit(batch) }
                }
                Path.MAINTENANCE -> {
                    observer.createStatement().use {
                        it.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '2 days'")
                    }
                    lock()
                    // Flyway can borrow two connections during synchronous startup.
                    // Give the worker and its cleanup exactly one shared Hikari slot.
                    val initializer = Thread.currentThread()
                    maintenance = Jpgmq.start(object : DataSource by observed {
                        override fun getConnection(): Connection =
                            if (Thread.currentThread() === initializer) startup.connection else observed.connection
                    }, scope)
                }
                else -> {
                    val client = AsyncPublisher(observed, topic, AsyncPublisherConfig(maxBatchRecords = 1), scope)
                    publisher = client
                    lock()
                    pending = runBlocking { client.submit(record) }
                }
            }
            gates.identified.awaitGate()
        }

        private fun lock() {
            if (order != Order.BLOCKED) return
            observer.autoCommit = false
            observer.createStatement().use { it.execute("LOCK TABLE jpgmq.${path.table} IN SHARE MODE") }
        }

        private fun stop() {
            stopping = tasks.submit {
                closer.set(Thread.currentThread())
                when (path) {
                    Path.CONSUMER -> if (order == Order.FAILED_ABORT) {
                        val error = assertThrows(ConsumerFailedException::class.java) { consumer!!.close() }
                        assertEquals("abort rejected", assertInstanceOf(SQLException::class.java, error.cause).message)
                    } else consumer!!.close()
                    Path.MAINTENANCE -> maintenance!!.close()
                    Path.PARENT -> runBlocking { parent.cancel(); parent.join() }
                    Path.PUBLISHER -> runBlocking { publisher!!.abort() }
                }
            }
        }

        fun run() {
            try {
                start()
                if (order == Order.BLOCKED) blocked() else handoff()
                finish()
                if (order != Order.BLOCKED) verifyCommit()
            } finally {
                gates.release()
                if (!observer.autoCommit) observer.rollback()
                parent.cancel()
                // Preserve the first failure. All successful paths already joined the jobs.
                runCatching {
                    if (stopping == null && (consumer != null || maintenance != null || publisher != null)) stop()
                    stopping?.get(8, SECONDS)
                }
                tasks.shutdownNow()
            }
        }

        private fun handoff() {
            gates.committed.awaitGate()
            verifyCommit()
            assertEquals("idle", observer.one("SELECT state FROM pg_stat_activity WHERE pid=${gates.target.get().pid}"))
            when (order) {
                Order.REUSE, Order.RETURN -> {
                    gates.reply.countDown()
                    gates.recycled.awaitGate()
                    borrower(reuse = true)
                    gates.resume.countDown()
                    assertEquals(0, gates.calls.get(), "abort reached the reused backend")
                    assertEquals(0, gates.attempts.get(), "abort attempted after pool return")
                }
                else -> {
                    val jobs = parent.children.single().children.toList()
                    stop()
                    gates.selected.awaitGate()
                    if (order == Order.CANCEL) {
                        gates.reply.countDown()
                        gates.returning.awaitGate()
                        // Either the old owner enters pool close or the owner parks on the drain
                        // condition. Require positive evidence before freeing the selected delegate.
                        awaitState {
                            gates.closing.count == 0L || LockSupport.getBlocker(gates.owner) is Condition
                        }
                        gates.allowAbort.countDown()
                    } else {
                        if (order == Order.FAILED_ABORT) awaitStop(jobs) else gates.aborted.awaitGate()
                        gates.reply.countDown()
                    }
                    gates.recycled.awaitGate()
                    assertFalse(gates.wrongCloser.get(), "canceller closed an owner's loan")
                    assertFalse(gates.overtookAbort.get(), "pool close overtook physical abort")
                    assertFalse(gates.restored.get(), "restored a cancelled session")
                    assertEquals(if (order == Order.FAILED_ABORT) 2 else 1, gates.calls.get())
                    stopping!!.get(8, SECONDS)
                    borrower(reuse = false)
                }
            }
            if (gates.closeFailures.isEmpty()) {
                assertEquals(1, gates.closes.get())
            } else {
                // Hikari can report the aborted session while evicting it on the first close.
                assertTrue(loans is HikariDataSource)
                assertEquals(0L, gates.aborted.count)
                assertEquals(listOf(1 to "08003"), gates.closeFailures)
                assertEquals(2, gates.closes.get())
            }
        }

        private fun borrower(reuse: Boolean) {
            val xid = loans.connection.use { next ->
                val physical = next.physical()
                if (reuse) assertSame(gates.target.get(), physical) else assertNotSame(gates.target.get(), physical)
                assertEquals(reuse, physical.pid == gates.target.get().pid)
                next.autoCommit = false
                val id = next.one("INSERT INTO marker VALUES (1) RETURNING pg_current_xact_id()")
                assertEquals("in progress", status(id))
                assertEquals("0", observer.one("SELECT count(*) FROM marker"))
                if (order == Order.RETURN) {
                    // The worker is paused outside Hikari. Wait for the publisher watcher to
                    // finish or the blocking close caller to reach its join, with B still open.
                    val jobs = parent.children.single().children.toList()
                    stop()
                    awaitStop(jobs)
                    gates.resume.countDown()
                    if (publisher != null) stopping!!.get(8, SECONDS)
                }
                assertEquals("$id/${physical.pid}", next.one("SELECT concat(pg_current_xact_id(),'/',pg_backend_pid())"))
                next.commit()
                id
            }
            assertEquals("committed", status(xid))
            assertEquals("1", observer.one("SELECT count(*) FROM marker WHERE id=1"))
        }

        private fun awaitStop(jobs: List<Job>) {
            awaitState {
                if (publisher != null) jobs.any { it.isCompleted }
                else closer.get()?.let { thread ->
                    // Consumer waits for the foreground lock. Maintenance joins via runBlocking.
                    thread.state == Thread.State.WAITING || LockSupport.getBlocker(thread) is Job
                } == true
            }
        }

        private fun blocked() {
            val pid = gates.target.get().pid
            val blocker = observer.one("SELECT pg_backend_pid()")
            fun blockedByUs() = observer.one("SELECT $blocker=ANY(pg_blocking_pids($pid))") == "t"
            awaitState { blockedByUs() }
            val start = System.nanoTime()
            stop()
            gates.aborted.awaitGate()
            gates.recycled.awaitGate()
            awaitState { !blockedByUs() }
            assertTrue(System.nanoTime() - start < SECONDS.toNanos(3), "waited for statement timeout")
            observer.rollback()
            observer.autoCommit = true
            stopping!!.get(8, SECONDS)
            assertFalse(gates.wrongCloser.get())
            when (path) {
                Path.CONSUMER -> assertEquals("0", observer.one("SELECT next_offset FROM jpgmq.group_assignments"))
                Path.MAINTENANCE -> assertEquals("0", observer.one("SELECT generation FROM jpgmq.maintenance_topics"))
                else -> assertEquals("0", observer.one("SELECT next_offset FROM jpgmq.partition_offsets"))
            }
        }

        private fun status(xid: String) = observer.one("SELECT pg_xact_status('$xid'::xid8)")

        private fun verifyCommit() {
            assertEquals("committed", status(gates.xid))
            assertEquals("0/0/00ff2a", observer.one("SELECT concat_ws('/',partition_id,record_offset,encode(value,'hex')) FROM jpgmq.topic_${topic.id}"))
            assertEquals("1", observer.one("SELECT next_offset FROM jpgmq.partition_offsets WHERE partition_id=0"))
            if (path == Path.CONSUMER) assertEquals("1", observer.one("SELECT next_offset FROM jpgmq.group_assignments"))
            if (path == Path.MAINTENANCE) assertEquals("1", observer.one("SELECT generation FROM jpgmq.maintenance_topics"))
        }

        private fun finish() {
            stopping?.get(8, SECONDS)
            if (order == Order.REUSE) {
                publisher?.close()
                commit?.get(8, SECONDS)
                consumer?.close()
                maintenance?.close()
            }
            pending?.let {
                assertTrue(it.isCompleted)
                assertTrue(publisher!!.isClosed)
                if (order == Order.LOST || order == Order.BLOCKED) {
                    val failure = assertThrows(PublicationException::class.java) { runBlocking { it.await() } }
                    assertEquals(if (order == Order.LOST) PublicationOutcome.UNKNOWN else PublicationOutcome.NOT_COMMITTED, failure.outcome)
                    assertTrue(failure.records.isEmpty())
                } else assertEquals(receipt, runBlocking { it.await() })
            }
            commit?.let {
                if (order == Order.BLOCKED || order == Order.LOST) {
                    val error = assertThrows(java.util.concurrent.ExecutionException::class.java) { it.get(8, SECONDS) }
                    val expected = if (order == Order.LOST) ConsumerCommitOutcome.UNKNOWN else ConsumerCommitOutcome.NOT_COMMITTED
                    assertEquals(expected, (error.cause as ConsumerCommitException).outcome)
                } else it.get(8, SECONDS)
                assertEquals("0", observer.one("SELECT count(*) FROM jpgmq.group_members"))
            }
            maintenance?.let {
                assertFalse(it.isRunning)
                assertNull(it.lastFailure)
                assertEquals("0", observer.one("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
            }
            runBlocking { withTimeout(5000) { parent.children.toList().forEach { it.join() } } }
            assertFalse(parent.children.any())
        }
    }

    private companion object {
        fun Connection.physical(): Physical = if (this is Physical) this else unwrap(Physical::class.java)

        fun Connection.one(sql: String): String = createStatement().use { statement ->
            statement.queryTimeout = 4
            statement.executeQuery(sql).use { rows ->
                check(rows.next()) { sql }
                rows.getString(1).also { check(!rows.next()) { sql } }
            }
        }

        // Maintenance interrupts its worker during stop. Keep the gate in place and
        // preserve the flag so the test exercises the actual interrupted return.
        fun CountDownLatch.awaitGate() {
            val until = System.nanoTime() + SECONDS.toNanos(8)
            var interrupted = false
            try {
                while (true) {
                    try {
                        check(await(until - System.nanoTime(), java.util.concurrent.TimeUnit.NANOSECONDS)) { "gate timed out" }
                        return
                    } catch (_: InterruptedException) { interrupted = true }
                }
            } finally { if (interrupted) Thread.currentThread().interrupt() }
        }

        fun awaitState(ready: () -> Boolean) {
            val until = System.nanoTime() + SECONDS.toNanos(4)
            while (!ready()) {
                check(System.nanoTime() < until) { "barrier was never reached" }
                Thread.yield()
            }
        }
    }
}
