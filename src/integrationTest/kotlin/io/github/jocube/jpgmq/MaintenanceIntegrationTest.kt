package io.github.jocube.jpgmq

import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class MaintenanceIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private val workers=mutableListOf<Maintenance>()
    private val consumers=mutableListOf<Consumer>()

    @BeforeEach fun initialize() { database=TestDatabase(); source=database.dataSource(); Jpgmq.initialize(source) }
    @AfterEach fun cleanup() {
        try { workers.forEach(Maintenance::close); consumers.forEach { try { it.close() } catch(_: ConsumerFailedException) { } } }
        finally { database.close() }
    }

    @Test fun `one claimed pass bounds compaction work and yields with uncovered input remaining`() {
        val topic=compactionInput(90000)
        val reached=CountDownLatch(1);val release=CountDownLatch(1);val first=AtomicBoolean(true)
        val gated=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="prepareStatement" && (args!![0] as String).contains("owner_id=NULL,lease_until=NULL,partition_cursor")) {
                val statement=result as PreparedStatement
                object : PreparedStatement by statement {
                    override fun executeUpdate(): Int {
                        if(first.compareAndSet(true,false)) { reached.countDown();check(release.await(10,TimeUnit.SECONDS)) }
                        return statement.executeUpdate()
                    }
                }
            } else result
        }
        val worker=start(gated)
        try {
            assertTrue(reached.await(10,TimeUnit.SECONDS))
            val folded=scalar("SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id}")!!.toLong()
            assertTrue(folded in 10000L..80000L,"A pass must publish work and yield within its job and time budgets: $folded")
            assertTrue(folded<90000)
            assertEquals(folded.toString(),scalar("SELECT count(*) FROM jpgmq.compacted_${topic.id}"))
            // Finishing a claim does not retain publisher partition or window locks.
            assertEquals(90000L,Publisher(source,topic).publish(PublishRecord(byteArrayOf(1),byteArrayOf(-1))).offset)
        } finally { release.countDown() }
        worker.close()
    }

    @Test fun `a later job failure preserves earlier publications and a replacement resumes the pass`() {
        val topic=compactionInput()
        val locks=AtomicInteger()
        val fault=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="prepareStatement" && (args!![0] as String).contains("FROM jpgmq.compaction_state s JOIN")) {
                val statement=result as PreparedStatement
                object : PreparedStatement by statement {
                    override fun executeQuery(): java.sql.ResultSet {
                        if(locks.incrementAndGet()>=4)throw SQLException("second job interrupted","08006")
                        return statement.executeQuery()
                    }
                }
            } else result
        }
        val first=start(fault)
        await { first.lastFailure!=null }
        first.close()
        assertEquals("10000",scalar("SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id}"))
        assertEquals("10000",scalar("SELECT count(*) FROM jpgmq.compacted_${topic.id}"))
        database.execute("UPDATE jpgmq.maintenance_topics SET next_run=clock_timestamp()")
        val replacement=start()
        await { scalar("SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id}")=="12000" }
        replacement.close()
        assertEquals("12000",scalar("SELECT count(*) FROM jpgmq.compacted_${topic.id}"))
        assertEquals("0",scalar("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
    }

    @Test fun `public startup automatically rotates and retains without a consumer or external scheduler`() {
        val topic=topic("events",retention=Duration.ofMillis(1))
        publish(topic); oldActive(topic)
        val runtime=Jpgmq.start(source).also(workers::add)
        await { scalar("SELECT state FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND window_id=0")=="reclaimed" }
        assertEquals("1",scalar("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}"))
        assertEquals("1",scalar("SELECT next_offset FROM jpgmq.replay_floors WHERE topic_id=${topic.id}"))
        assertTrue(runtime.completedTasks>=2); assertNull(runtime.lastFailure)
    }

    @Test fun `automatic compacted maintenance publishes reclaims and expires with ordinary privileges`() {
        database.execute("REVOKE CREATE ON DATABASE ${database.name} FROM ${database.name}")
        val topic=topic("state",true,Duration.ofMillis(1))
        publish(topic,"live","L"); publish(topic,"gone",null); oldActive(topic)
        val wal=scalar("SELECT pg_current_wal_insert_lsn()::text")
        val started=System.nanoTime()
        val runtime=start()
        await { scalar("SELECT deletion_offset FROM jpgmq.replay_floors WHERE topic_id=${topic.id}")=="2" && scalar("SELECT state FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND window_id=0")=="reclaimed" }
        assertEquals("false",scalar("SELECT (rolsuper OR rolcreatedb OR rolcreaterole OR rolreplication OR rolbypassrls)::text FROM pg_roles WHERE rolname=current_user"))
        assertNull(runtime.lastFailure)
        runtime.close()
        val output=java.nio.file.Path.of("build/maintenance"); java.nio.file.Files.createDirectories(output)
        java.nio.file.Files.writeString(output.resolve("active.txt"),"2-record compacted lifecycle: rotate, compact, reclaim, expire; elapsed_ms=${(System.nanoTime()-started)/1_000_000.0}, completed_passes=${runtime.completedTasks}, claim_generation=${scalar("SELECT generation FROM jpgmq.maintenance_topics")}, approximate_cluster_wal_bytes=${scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)::text")}\n")
        Consumer.bootstrap(source,topic,GroupConfig("rebuild")).use { consumer ->
            val batch=consumer.poll(wait=Duration.ZERO)
            assertEquals(listOf("live"),batch.records.map { String(it.key!!) }); consumer.commit(batch)
        }
    }

    @Test fun `idle polling writes no task metadata and holds no connection between cycles`() {
        topic("idle",true)
        val scans=CountDownLatch(3); val open=AtomicInteger(); val peak=AtomicInteger(); val queries=AtomicInteger()
        val measured=faultSource { connection,method,args ->
            if(method.name=="prepareStatement" || method.name=="createStatement")queries.incrementAndGet()
            if(method.name=="prepareStatement" && (args!![0] as String).contains("FROM jpgmq.topics t JOIN jpgmq.maintenance_topics"))scans.countDown()
            invoke(connection,method,args)
        }
        val tracked=object : DataSource by measured {
            override fun getConnection(): Connection {
                peak.accumulateAndGet(open.incrementAndGet(),::maxOf)
                val raw=measured.connection; val once=AtomicBoolean()
                return proxy(raw) { connection,method,args ->
                    try { invoke(connection,method,args) } finally { if(method.name=="close" && once.compareAndSet(false,true))open.decrementAndGet() }
                }
            }
        }
        val before=scalar("SELECT xmin::text||':'||generation FROM jpgmq.maintenance_topics")
        val wal=scalar("SELECT pg_current_wal_insert_lsn()::text")
        val runtime=start(tracked)
        assertTrue(scans.await(10,TimeUnit.SECONDS)); runtime.close()
        assertEquals(before,scalar("SELECT xmin::text||':'||generation FROM jpgmq.maintenance_topics"))
        assertEquals("1",scalar("SELECT count(*) FROM jpgmq.storage_windows"))
        assertEquals(0,open.get()); assertEquals(1,peak.get()); assertEquals(0L,runtime.completedTasks)
        val bytes=scalar("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)::text")
        val output=java.nio.file.Path.of("build/maintenance"); java.nio.file.Files.createDirectories(output)
        java.nio.file.Files.writeString(output.resolve("idle.txt"),"3 idle scans, 1 topic, explicit_statements=${queries.get()}, peak_connections=${peak.get()}, idle_connections=${open.get()}, approximate_cluster_wal_bytes=$bytes, task xmin/generation unchanged\n")
    }

    @Test fun `competing instances rotate once and fair bounded cycles service more than two topics`() {
        val topics=List(5) { topic("events$it").also { t -> publish(t); oldActive(t) } }
        val a=start(); val b=start()
        await { scalar("SELECT count(*) FROM jpgmq.topics WHERE active_window=1")=="5" }
        a.close(); b.close()
        assertEquals("10",scalar("SELECT count(*) FROM jpgmq.storage_windows"))
        assertEquals("0",scalar("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
        topics.forEach { assertEquals("1",scalar("SELECT next_offset FROM jpgmq.window_partition_ends WHERE topic_id=${it.id} AND window_id=0")) }
    }

    @Test fun `a topic skipped by the task budget keeps its partition probe for its first pass`() {
        val topics=List(3) { n ->
            val t=transaction { Jpgmq.createTopic(it,TopicConfig("state$n", 2, true, compactionLag = Duration.ofMillis(1), tombstoneRetention = Duration.ofMillis(1))) }
            Publisher(source,t).publish(PublishRecord(null,byteArrayOf(1),partition=0))
            seal(t)
            while(Compaction.compact(source,t)!=null) { }
            transaction { StorageWindows.provision(it,t,2) }
            t
        }
        val third=topics.last()
        val finished=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val observed=object : DataSource by source {
            override fun getConnection(): Connection {
                val raw=source.connection
                var thirdFinish=false
                return proxy(raw) { connection,method,args ->
                    val result=invoke(connection,method,args)
                    if(method.name=="prepareStatement" && (args!![0] as String).startsWith("UPDATE jpgmq.maintenance_topics SET owner_id=NULL,lease_until=NULL,partition_cursor=")) {
                        return@proxy Proxy.newProxyInstance(PreparedStatement::class.java.classLoader,arrayOf(PreparedStatement::class.java)) { _,m,a ->
                            if(m.name=="setLong" && a!![0]==7 && a[1]==third.id)thirdFinish=true
                            invoke(result!!,m,a)
                        }
                    }
                    if(method.name=="commit" && thirdFinish && once.compareAndSet(true,false)) { finished.countDown(); release.await() }
                    result
                }
            }
        }
        val runtime=start(observed)
        try {
            assertTrue(finished.await(10,TimeUnit.SECONDS))
            assertEquals("0",scalar("SELECT count(*) FROM jpgmq.compacted_${third.id} WHERE value IS NULL"))
            assertEquals("1",scalar("SELECT partition_cursor FROM jpgmq.maintenance_topics WHERE topic_id=${third.id}"))
        } finally { release.countDown(); runtime.close() }
    }

    @Test fun `bounded topic pages eventually service topics beyond the first catalog page`() {
        repeat(11) { n -> topic("page$n").also { publish(it); oldActive(it) } }
        start()
        await { scalar("SELECT count(*) FROM jpgmq.topics WHERE active_window=1")=="11" }
    }

    @Test fun `a stalled topic does not prevent another instance maintaining unrelated topics`() {
        val first=topic("first"); publish(first); oldActive(first)
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val blocked=faultSource { connection,method,args ->
            if(method.name=="prepareStatement" && (args!![0] as String).contains("SELECT active_window, current_setting") && once.compareAndSet(true,false)) {
                entered.countDown(); release.await()
            }
            invoke(connection,method,args)
        }
        val a=start(blocked)
        try {
            assertTrue(entered.await(10,TimeUnit.SECONDS))
            val other=topic("other"); publish(other); oldActive(other)
            val b=start()
            await { scalar("SELECT active_window FROM jpgmq.topics WHERE id=${other.id}")=="1" }
            assertEquals("0",scalar("SELECT active_window FROM jpgmq.topics WHERE id=${first.id}"))
            b.close()
        } finally { release.countDown(); a.close() }
    }

    @Test fun `shutdown during publisher blocking rotation leaves a prepared window for restart`() {
        val topic=topic("events"); publish(topic); oldActive(topic)
        val entered=CountDownLatch(1); val release=CountDownLatch(1)
        val publisher=faultSource { connection,method,args ->
            if(method.name=="commit") { entered.countDown(); release.await() }
            invoke(connection,method,args)
        }
        val executor=Executors.newSingleThreadExecutor()
        try {
            val future=executor.submit { Publisher(publisher,topic).publish(PublishRecord(byteArrayOf(2),byteArrayOf(2))) }
            assertTrue(entered.await(10,TimeUnit.SECONDS))
            val runtime=start()
            await { scalar("SELECT count(*) FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND state='prepared'")=="1" }
            runtime.close()
            assertFalse(runtime.isRunning)
            assertEquals("0",scalar("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}"))
            release.countDown(); future.get(10,TimeUnit.SECONDS)
            start()
            await { scalar("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}")=="1" }
            assertEquals("2",scalar("SELECT next_offset FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id} AND window_id=0"))
        } finally { release.countDown(); executor.shutdownNow() }
    }

    @Test fun `crashed compaction preparation resumes its durable job on another instance`() {
        val topic=topic("state",true,Duration.ofMillis(1)); publish(topic); seal(topic)
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val blocked=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="prepareStatement" && (args!![0] as String).startsWith("WITH prefix AS MATERIALIZED") && once.compareAndSet(true,false)) {
                return@faultSource Proxy.newProxyInstance(PreparedStatement::class.java.classLoader,arrayOf(PreparedStatement::class.java)) { _,m,a ->
                    if(m.name=="executeQuery") { entered.countDown(); release.await() }
                    invoke(result!!,m,a)
                }
            }
            result
        }
        val a=start(blocked)
        try {
            assertTrue(entered.await(10,TimeUnit.SECONDS))
            assertEquals("building",scalar("SELECT status FROM jpgmq.compaction_state"))
            a.close()
            val job=scalar("SELECT job_id FROM jpgmq.compaction_state")
            start()
            await { scalar("SELECT next_offset FROM jpgmq.compaction_frontiers")=="1" }
            assertEquals(job,scalar("SELECT job_id FROM jpgmq.compaction_state"))
        } finally { release.countDown() }
    }

    @Test fun `expired claims can be replaced and stale generations cannot start new transactions`() {
        val topic=topic("events"); publish(topic); oldActive(topic)
        val old=transaction { checkNotNull(MaintenanceClaims.claim(it,topic.id,UUID.randomUUID())) }
        database.execute("UPDATE jpgmq.maintenance_topics SET lease_until=clock_timestamp()-interval '1 second'")
        start()
        await { scalar("SELECT active_window FROM jpgmq.topics")=="1" }
        val connections=MaintenanceConnections(source) { true }
        try {
            connections.source(old).connection.use { connection ->
                connection.autoCommit=false
                assertThrows(MaintenanceOwnershipLost::class.java) { connection.prepareStatement("SELECT 1").close() }
                connection.rollback()
            }
        } finally { connections.abort() }
    }

    @Test fun `transactional fencing pins ownership and rechecks after every commit`() {
        val topic=topic("events")
        val claim=transaction { checkNotNull(MaintenanceClaims.claim(it,topic.id,UUID.randomUUID())) }
        val connections=MaintenanceConnections(source) { true }
        try {
            connections.source(claim).connection.use { connection ->
                connection.autoCommit=false
                StorageWindows.provision(connection,topic,1)
                assertNull(transaction { MaintenanceClaims.claim(it,topic.id,UUID.randomUUID()) })
                connection.prepareStatement("UPDATE jpgmq.maintenance_topics SET lease_until=clock_timestamp()-interval '1 second' WHERE topic_id=?").use { it.setLong(1,topic.id); it.executeUpdate() }
                connection.commit()
                val replacement=transaction { checkNotNull(MaintenanceClaims.claim(it,topic.id,UUID.randomUUID())) }
                assertTrue(replacement.generation>claim.generation)
                assertThrows(MaintenanceOwnershipLost::class.java) { StorageWindows.activate(connection,topic,1) }
                connection.rollback()
                assertEquals("0",scalar("SELECT active_window FROM jpgmq.topics"))
            }
        } finally { connections.abort() }
    }

    @Test fun `database loss is observable and recovery resumes after all instances have restarted`() {
        val topic=topic("events"); publish(topic); oldActive(topic)
        val down=AtomicBoolean(true)
        val unavailable=object : DataSource by source {
            override fun getConnection(): Connection { if(down.get())throw SQLException("injected connection loss","08006"); return source.connection }
        }
        val failed=start(unavailable)
        await { failed.lastFailure!=null }
        failed.close(); assertFalse(failed.isRunning)
        assertEquals("0",scalar("SELECT active_window FROM jpgmq.topics"))
        down.set(false)
        val recovered=start(unavailable)
        await { scalar("SELECT active_window FROM jpgmq.topics")=="1" }
        assertNull(recovered.lastFailure)
    }

    @Test fun `persistent task failure is logged recorded and backoff remains bounded`() {
        val topic=topic("events"); publish(topic); oldActive(topic)
        database.execute("""
            CREATE FUNCTION jpgmq.reject_window() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'injected provisioning failure'; END $$;
            CREATE TRIGGER reject_window BEFORE INSERT ON jpgmq.storage_windows FOR EACH ROW EXECUTE FUNCTION jpgmq.reject_window()
        """.trimIndent())
        val runtime=start()
        await { scalar("SELECT failures FROM jpgmq.maintenance_topics")!!.toInt()>=2 }
        assertNotNull(runtime.lastFailure)
        assertTrue(scalar("SELECT last_error FROM jpgmq.maintenance_topics")!!.contains("injected provisioning failure"))
        assertEquals("true",scalar("SELECT (next_run>clock_timestamp()-interval '1 second' AND next_run<clock_timestamp()+interval '61 seconds')::text FROM jpgmq.maintenance_topics"))
        database.execute("DROP TRIGGER reject_window ON jpgmq.storage_windows")
        await { scalar("SELECT active_window FROM jpgmq.topics")=="1" && scalar("SELECT failures FROM jpgmq.maintenance_topics")=="0" }
    }

    @Test fun `automatic compaction and reclamation honor bootstrap until completion then expire tombstones`() {
        val topic=topic("state",true,Duration.ofMillis(1))
        publish(topic,"live","L"); publish(topic,"gone",null); seal(topic)
        val consumer=Consumer.bootstrap(source,topic,GroupConfig("view",lease=Duration.ofDays(1))).also(consumers::add)
        start()
        await { scalar("SELECT next_offset FROM jpgmq.compaction_frontiers")=="2" && scalar("SELECT state FROM jpgmq.storage_windows WHERE window_id=0")=="reclaimed" }
        assertEquals("0",scalar("SELECT deletion_offset FROM jpgmq.replay_floors"))
        val batch=consumer.poll(wait=Duration.ZERO)
        assertTrue(batch.records.any { it.value==null }); consumer.commit(batch)
        await { scalar("SELECT deletion_offset FROM jpgmq.replay_floors")=="2" }
    }

    @Test fun `expired abandoned bootstrap is invalidated by automatic maintenance without consumer lag checks`() {
        val topic=topic("state",true,Duration.ofMillis(1))
        publish(topic,"gone",null); seal(topic)
        val consumer=Consumer.bootstrap(source,topic,GroupConfig("view")).also(consumers::add)
        consumer.close()
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()-interval '1 second'")
        start()
        await { scalar("SELECT deletion_offset FROM jpgmq.replay_floors")=="1" }
        assertEquals("false:true",scalar("SELECT bootstrap_complete||':'||(bootstrap_valid_until IS NULL) FROM jpgmq.group_assignments"))
    }

    @Test fun `parent cancellation terminates the library job without canceling another instance or owning the source`() {
        val parent=SupervisorJob()
        val first=Maintenance(source,CoroutineScope(Dispatchers.Default+parent),50).also(workers::add)
        val second=start()
        parent.cancel(); first.close()
        assertFalse(first.isRunning); assertFalse(parent.children.any())
        assertTrue(second.isRunning)
        val topic=topic("events"); publish(topic); oldActive(topic)
        await { scalar("SELECT active_window FROM jpgmq.topics")=="1" }
        second.close(); source.assertReleased()
    }

    enum class Stage { CHECKOUT, CATALOG, CLAIM }

    @Timeout(30)
    @ParameterizedTest
    @CsvSource("CHECKOUT,true", "CHECKOUT,false", "CATALOG,true", "CATALOG,false", "CLAIM,true", "CLAIM,false")
    fun `maintenance stop is quiet throughout discovery and claim`(stage: Stage, close: Boolean) {
        val topic = topic("events")
        publish(topic)
        oldActive(topic)
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val interrupted = AtomicBoolean()
        fun awaitStop() {
            entered.countDown()
            try {
                check(release.await(10, TimeUnit.SECONDS))
            } catch (_: InterruptedException) {
                // A pool can consume the interrupt and still hand back a connection.
                interrupted.set(true)
            }
        }
        val gated = object : DataSource by source {
            override fun getConnection(): Connection {
                val raw = source.connection
                if (stage == Stage.CHECKOUT && entered.count > 0) awaitStop()
                return object : Connection by raw {
                    override fun prepareStatement(sql: String): PreparedStatement {
                        val statement = raw.prepareStatement(sql)
                        val target = when (stage) {
                            Stage.CHECKOUT -> false
                            Stage.CATALOG -> sql.contains("JOIN jpgmq.maintenance_topics m")
                            Stage.CLAIM -> sql.startsWith("UPDATE jpgmq.maintenance_topics SET owner_id=?")
                        }
                        if (!target) return statement
                        return object : PreparedStatement by statement {
                            override fun executeQuery(): java.sql.ResultSet = statement.executeQuery().use {
                                // The query ran, but the worker has not received its result.
                                awaitStop()
                                throw SQLException("Statement interrupted during shutdown", "57014")
                            }
                        }
                    }
                }
            }
        }
        val parent = SupervisorJob()
        val uncaught = CopyOnWriteArrayList<Throwable>()
        val handler = CoroutineExceptionHandler { _, error -> uncaught.add(error) }
        val worker = Maintenance(gated, CoroutineScope(parent + handler)).also(workers::add)
        try {
            assertTrue(entered.await(8, TimeUnit.SECONDS))
            if (close) worker.close() else runBlocking { withTimeout(10000) { parent.cancelAndJoin() } }
            assertTrue(interrupted.get())
            assertFalse(worker.isRunning)
            assertTrue(parent.children.none())
            assertNull(worker.lastFailure)
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
            source.assertReleased()
            assertTrue(uncaught.isEmpty(), uncaught.toString())
        } finally {
            release.countDown()
            parent.cancel()
        }
    }

    @Test fun `a running worker reports a checkout failure and retries`() {
        val topic = topic("events")
        publish(topic)
        oldActive(topic)
        val failure = SQLException("pool unavailable", "08001")
        val first = AtomicBoolean(true)
        val worker = start(object : DataSource by source {
            override fun getConnection(): Connection {
                if (first.compareAndSet(true, false)) throw failure
                return source.connection
            }
        })
        await { worker.completedTasks > 0 }
        assertSame(failure, worker.lastFailure)
        assertTrue(worker.isRunning)
    }

    @Test fun `shutdown still reports failure to release owned claims`() {
        val catalog = CountDownLatch(1)
        val failure = SQLException("release failed", "08006")
        val worker = start(faultSource { connection, method, args ->
            if (method.name == "prepareStatement") {
                val sql = args!![0] as String
                if (sql.contains("JOIN jpgmq.maintenance_topics m")) catalog.countDown()
                if (sql.endsWith("SET owner_id=NULL,lease_until=NULL WHERE owner_id=?")) throw failure
            }
            invoke(connection, method, args)
        })
        assertTrue(catalog.await(8, TimeUnit.SECONDS))
        worker.close()
        assertSame(failure, worker.lastFailure)
    }

    @Test fun `session timeouts are bounded and restored before a pooled connection is returned`() {
        val topic=topic("events")
        val claim=transaction { checkNotNull(MaintenanceClaims.claim(it,topic.id,UUID.randomUUID())) }
        val raw=source.connection
        raw.createStatement().use { it.execute("SET statement_timeout='2min'") }
        val priorNetwork=raw.networkTimeout
        raw.transactionIsolation=Connection.TRANSACTION_REPEATABLE_READ
        val returned=AtomicBoolean()
        val pool=object : DataSource by source {
            override fun getConnection(): Connection = proxy(raw) { connection,method,args ->
                if(method.name=="close") { returned.set(true); null } else invoke(connection,method,args)
            }
        }
        val connections=MaintenanceConnections(pool) { true }
        try {
            connections.source(claim).connection.use { connection ->
                assertEquals(Connection.TRANSACTION_READ_COMMITTED,connection.transactionIsolation)
                assertEquals("5s",connection.createStatement().use { it.executeQuery("SHOW statement_timeout").use { rows -> rows.next(); rows.getString(1) } })
                connection.autoCommit=false
                assertEquals("1min",connection.createStatement().use { it.executeQuery("SHOW transaction_timeout").use { rows -> rows.next(); rows.getString(1) } })
                connection.commit()
            }
            assertTrue(returned.get()); assertTrue(raw.autoCommit); assertEquals(priorNetwork,raw.networkTimeout)
            assertEquals(Connection.TRANSACTION_REPEATABLE_READ,raw.transactionIsolation)
            assertEquals("2min",raw.createStatement().use { it.executeQuery("SHOW statement_timeout").use { rows -> rows.next(); rows.getString(1) } })
        } finally { raw.close() }
    }

    @Test fun `interrupted automatic detach is finalized after restart with at most two work connections`() {
        val topic=topic("events",retention=Duration.ofMillis(1)); publish(topic); seal(topic)
        val named=object : DataSource by source {
            override fun getConnection(): Connection = source.connection.apply { createStatement().use { it.execute("SET application_name='auto-detach'") } }
        }
        source.connection.use { old ->
            old.autoCommit=false
            old.createStatement().use { it.executeQuery("SELECT count(*) FROM jpgmq.topic_${topic.id}").use { rows -> assertTrue(rows.next()) } }
            val runtime=start(named)
            try {
                await { scalar("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass AND inhdetachpending")=="1" }
                assertEquals("2",scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='auto-detach'"))
                assertEquals(1L,publish(topic,"new","V").offset)
                runtime.close()
                assertEquals("1",scalar("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass AND inhdetachpending"))
                await { scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='auto-detach'")=="0" }
            } finally { runtime.close(); old.rollback() }
        }
        start()
        await { scalar("SELECT state FROM jpgmq.storage_windows WHERE window_id=0")=="reclaimed" }
        assertEquals("true",scalar("SELECT (to_regclass('jpgmq.topic_${topic.id}_w0') IS NULL)::text"))
        assertEquals(listOf(1L),PartitionReader(source,topic).use { it.read(0,1).records.map { r -> r.offset } })
    }

    @Test fun `a lost claim commit reply is released by instance identity and recovered without waiting for its lease`() {
        val topic=topic("events"); publish(topic); oldActive(topic)
        val once=AtomicBoolean(true)
        val broken=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="commit" && once.compareAndSet(true,false))throw SQLException("lost claim response","08006")
            result
        }
        val runtime=start(broken)
        await { scalar("SELECT active_window FROM jpgmq.topics")=="1" }
        assertNotNull(runtime.lastFailure)
        assertTrue(scalar("SELECT generation FROM jpgmq.maintenance_topics")!!.toLong()>=2)
        runtime.close()
        assertEquals("0",scalar("SELECT count(*) FROM jpgmq.maintenance_topics WHERE owner_id IS NOT NULL"))
    }

    @Test fun `timeout setup failure also restores a live pooled session`() {
        val raw=source.connection
        raw.createStatement().use { it.execute("SET statement_timeout='2min'") }
        val originalNetwork=raw.networkTimeout
        val once=AtomicBoolean(true)
        val pool=object : DataSource by source {
            override fun getConnection(): Connection = proxy(raw) { connection,method,args ->
                if(method.name=="close")return@proxy null
                val result=invoke(connection,method,args)
                if(method.name=="createStatement") {
                    return@proxy Proxy.newProxyInstance(java.sql.Statement::class.java.classLoader,arrayOf(java.sql.Statement::class.java)) { _,m,a ->
                        val outcome=invoke(result!!,m,a)
                        if(m.name=="execute" && (a!![0] as String).contains("set_config('statement_timeout'") && once.compareAndSet(true,false))throw SQLException("lost timeout setup response","08006")
                        outcome
                    }
                }
                result
            }
        }
        try {
            assertThrows(SQLException::class.java) { MaintenanceConnections(pool) { true }.source().connection.close() }
            assertEquals(originalNetwork,raw.networkTimeout)
            assertEquals("2min",raw.createStatement().use { it.executeQuery("SHOW statement_timeout").use { rows -> rows.next(); rows.getString(1) } })
        } finally { raw.close() }
    }

    @Test fun `partition scanning reaches eligible tombstones beyond empty and young partitions`() {
        val topic=transaction { Jpgmq.createTopic(it,TopicConfig("state", 3, true, compactionLag = Duration.ofHours(1), tombstoneRetention = Duration.ofHours(1))) }
        Publisher(source,topic).publish(listOf(PublishRecord(null,byteArrayOf(1),partition=1),PublishRecord(null,byteArrayOf(2),partition=2)))
        seal(topic); start()
        await { scalar("SELECT sum(next_offset) FROM jpgmq.compaction_frontiers")=="2" }
        database.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()-interval '2 hours' WHERE partition_id=2")
        await { scalar("SELECT deletion_offset FROM jpgmq.replay_floors WHERE partition_id=2")=="1" }
        assertEquals("0",scalar("SELECT deletion_offset FROM jpgmq.replay_floors WHERE partition_id=1"))
    }

    @Test fun `failed session restoration discards the connection instead of returning altered settings to a pool`() {
        val raw=source.connection
        val pool=object : DataSource by source {
            override fun getConnection(): Connection = proxy(raw) { connection,method,args ->
                if(method.name=="close")return@proxy null
                if(method.name=="prepareStatement" && (args!![0] as String).startsWith("SELECT set_config('statement_timeout',?"))throw SQLException("injected restore failure","08006")
                invoke(connection,method,args)
            }
        }
        try {
            val connection=MaintenanceConnections(pool) { true }.source().connection
            assertThrows(SQLException::class.java) { connection.close() }
            assertTrue(raw.isClosed)
        } finally { raw.close() }
    }

    private fun compactionInput(records: Int=12000): Topic {
        val topic=topic("bounded-compaction",true)
        Publisher(source,topic).publish(List(records) { PublishRecord(byteArrayOf(1),java.nio.ByteBuffer.allocate(4).putInt(it).array(),partition=0) })
        seal(topic)
        return topic
    }
    private fun topic(name: String, compacted: Boolean=false, retention: Duration=Duration.ofDays(1)) = transaction { Jpgmq.createTopic(it,TopicConfig(name,1,compacted, retention = if (compacted) null else retention, compactionLag = if (compacted) retention else Duration.ZERO, tombstoneRetention = if (compacted) retention else null)) }
    private fun publish(topic: Topic,key: String="key",value: String?="value") = Publisher(source,topic).publish(PublishRecord(value?.toByteArray(),key.toByteArray()))
    private fun oldActive(topic: Topic) = database.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='active'")
    private fun seal(topic: Topic) { transaction { StorageWindows.provision(it,topic,1) }; transaction { StorageWindows.activate(it,topic,1) }; database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 days' WHERE topic_id=${topic.id} AND state='sealed'") }
    private fun start(ds: DataSource=source) = Maintenance(ds,intervalMillis=50).also(workers::add)
    private fun scalar(sql: String): String? = database.query(sql).firstOrNull()
    private fun await(condition: ()->Boolean) {
        val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(20)
        while(System.nanoTime()<deadline) { if(condition())return; Thread.yield() }
        fail<Unit>("Maintenance did not reach the expected state")
    }
    private fun <T> transaction(action: (Connection)->T): T = source.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } } catch(error: Throwable) { connection.rollback(); throw error }
    }
    private fun faultSource(action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = proxy(source.connection,action)
    }
    private fun proxy(connection: Connection,action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): Connection =
        Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args -> action(connection,method,args) } as Connection
    private fun invoke(target: Any,method: java.lang.reflect.Method,args: Array<out Any?>?): Any? =
        try { method.invoke(target,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
}
