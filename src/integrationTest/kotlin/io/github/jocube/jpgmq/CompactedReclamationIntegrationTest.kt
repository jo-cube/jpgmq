package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

class CompactedReclamationIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic

    @BeforeEach
    fun initialize() {
        database=TestDatabase()
        source=database.dataSource()
        Jpgmq.initialize(source)
        topic=transaction { Jpgmq.createTopic(it,TopicConfig("state", 3, true, compactionLag = Duration.ofHours(1), tombstoneRetention = Duration.ofHours(1))) }
    }

    @AfterEach
    fun cleanup() { if (::database.isInitialized) database.close() }

    @Test
    fun `all partition frontiers must cover a sealed window before any source is removed`() {
        publish(0,"a","old");publish(0,"a","A");publish(1,"b","B")
        rotate(1);expire()
        assertFalse(Retention.reclaim(source,topic))
        val first=Compaction.compact(source,topic)!!
        assertEquals(0,first.partition)
        assertFalse(Retention.reclaim(source,topic)) // Partition 1 is still uncovered; partition 2 is empty.
        assertTrue(exists(0))
        drain()
        assertTrue(Retention.reclaim(source,topic))
        assertFalse(exists(0));assertTrue(exists(1))
        assertEquals(listOf(1L),read(0).map { it.offset })
        assertEquals(listOf(0L),read(1).map { it.offset })
        assertEquals(listOf("0:reclaimed","1:active"),states())
        assertEquals(listOf("0","0","0"),floors())
        assertFalse(Retention.reclaim(source,topic))
        assertFalse(transaction { Compaction.publish(it,topic,first) }) // No read of its deleted source.
        source.assertReleased()
    }

    @Test
    fun `active and unfinished sources survive including a ready job and its failed publication`() {
        publish(0,"a","old");publish(0,"a",null)
        assertFalse(Retention.reclaim(source,topic))
        rotate(1);expire()
        val ready=Compaction.prepare(source,topic)!!
        assertFalse(Retention.reclaim(source,topic))
        source.connection.use { applying ->
            applying.autoCommit=false
            Compaction.publish(applying,topic,ready)
            assertFalse(Retention.reclaim(source,topic)) // Its row lock excludes reclamation, even before F is visible.
            applying.rollback()
        }
        assertFalse(Retention.reclaim(source,topic))
        assertTrue(exists(0))
        transaction { Compaction.publish(it,topic,ready) }
        assertTrue(Retention.reclaim(source,topic))
        assertNull(read(0).single().value)
    }

    @Test
    fun `live old values tombstones and TOAST payloads survive removal of their original source windows`() {
        val payload=ByteArray(32768).also { java.util.Random(42).nextBytes(it) }
        val headers=listOf(Header("binary\u0000",byteArrayOf(0,-1)),Header("binary\u0000",byteArrayOf()))
        Publisher(source,topic).publish(listOf(PublishRecord(payload,byteArrayOf(0,-1),headers,0),PublishRecord(byteArrayOf(1),byteArrayOf(2),partition=1)))
        val original=read(0).single()
        rotate(1);expire();drain()
        Publisher(source,topic).publish(PublishRecord(null,byteArrayOf(2),partition=1))
        rotate(2);expire();drain()
        repeat(3) { publish(2,"recent-$it","$it");rotate(it+3L);expire();drain() }
        var reclaimed=0;while (Retention.reclaim(source,topic)) reclaimed++
        assertEquals(5,reclaimed)
        val retained=read(0).single()
        assertEquals(0L,retained.offset)
        assertArrayEquals(payload,retained.value)
        assertArrayEquals(original.key,retained.key)
        assertEquals(original.appendedAt,retained.appendedAt)
        assertEquals(headers,retained.headers)
        assertEquals(1L,read(1).single().offset)
        assertNull(read(1).single().value)
        assertEquals(listOf(0L,1L,2L),read(2).map { it.offset })
        assertEquals(listOf("1"),database.query("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass"))
        assertEquals(listOf("6"),database.query("SELECT count(*) FROM jpgmq.storage_windows WHERE topic_id=${topic.id}"))
        assertEquals(listOf("15"),database.query("SELECT count(*) FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id}"))
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `fully covered empty windows reclaim independently of tombstone lifetime`() {
        rotate(1)
        assertTrue(Retention.reclaim(source,topic))
        expire()
        assertFalse(Retention.reclaim(source,topic))
        assertTrue(read(0).isEmpty())
        val unlimited=transaction { Jpgmq.createTopic(it,TopicConfig("unlimited",1,true)) }
        transaction { StorageWindows.provision(it,unlimited,1) }
        transaction { StorageWindows.activate(it,unlimited,1) }
        expire(unlimited)
        assertTrue(Retention.reclaim(source,unlimited))
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `earliest latest durable resume reassignment and outstanding batches work after physical reclamation`() {
        publish(0,"a","old");publish(0,"b","B");publish(0,"a",null);publish(1,"x","X")
        rotate(1);expire()
        val group=GroupConfig("workers",InitialOffset.EARLIEST)
        Consumer(source,topic,group).use { a ->
            val outstanding=a.poll(maxRecords=1,wait=Duration.ZERO)
            assertEquals(0L,outstanding.records.single().offset)
            drain();assertTrue(Retention.reclaim(source,topic))
            a.commit(outstanding) // Fully compacted source removal is not a retention gap.
            a.commit(outstanding)
            Consumer(source,topic,group).use { b ->
                val state=mutableMapOf("a" to "old")
                val one=a.poll(wait=Duration.ZERO);val two=b.poll(wait=Duration.ZERO)
                for (record in one.records+two.records) {
                    val key=String(record.key!!)
                    if (record.value==null) state.remove(key) else state[key]=String(record.value)
                }
                a.commit(one);b.commit(two)
                assertEquals(mapOf("b" to "B","x" to "X"),state)
            }
        }
        Consumer(source,topic,group).use { assertTrue(it.poll(wait=Duration.ZERO).records.isEmpty()) }
        Consumer(source,topic,GroupConfig("fresh",InitialOffset.EARLIEST)).use { consumer ->
            val batch=consumer.poll(wait=Duration.ZERO)
            assertEquals(setOf(0 to 1L,0 to 2L,1 to 0L),batch.records.map { it.partition to it.offset }.toSet())
            consumer.commit(batch)
        }
        Consumer(source,topic,GroupConfig("latest")).use { consumer ->
            assertTrue(consumer.poll(wait=Duration.ZERO).records.isEmpty())
            publish(0,"after","A")
            val batch=consumer.poll(wait=Duration.ZERO)
            assertEquals(3L,batch.records.single().offset);consumer.commit(batch)
        }
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `compaction between successive polls and reclamation preserve incremental deletion continuity`() {
        publish(0,"stable","S");publish(0,"gone","old")
        rotate(1);expire();drain()
        val state=mutableMapOf<String,String>()
        Consumer(source,topic,GroupConfig("incremental",InitialOffset.EARLIEST)).use { consumer ->
            val initial=consumer.poll(wait=Duration.ZERO)
            initial.records.forEach { state[String(it.key!!)]=String(it.value!!) };consumer.commit(initial)
            assertTrue(Retention.reclaim(source,topic))
            publish(0,"gone",null);rotate(2);expire();drain()
            val deletion=consumer.poll(maxRecords=1,wait=Duration.ZERO)
            assertEquals(2L,deletion.records.single().offset)
            publish(0,"gone","back");publish(0,"stable",null)
            rotate(3);expire();drain()
            assertTrue(Retention.reclaim(source,topic));assertTrue(Retention.reclaim(source,topic))
            state.remove(String(deletion.records.single().key!!));consumer.commit(deletion)
            val next=consumer.poll(wait=Duration.ZERO)
            for (record in next.records) if (record.value==null) state.remove(String(record.key!!)) else state[String(record.key!!)]=String(record.value)
            consumer.commit(next)
            assertEquals(listOf(3L,4L),next.records.map { it.offset })
            assertEquals(mapOf("gone" to "back"),state)
        }
    }

    @Test
    fun `eligibility rollback and backend loss do not detach or change replay validity`() {
        eligible()
        source.connection.use { connection ->
            connection.autoCommit=false
            assertEquals(0L,Retention.prepareReclamation(connection,topic))
            assertEquals(listOf("0:sealed","1:active"),states())
            connection.rollback()
            assertFalse(connection.isClosed)
            assertEquals(0L,Retention.prepareReclamation(connection,topic))
            database.executeAsAdmin("SELECT pg_terminate_backend(${pid(connection)})")
            assertThrows(SQLException::class.java) { connection.commit() }
        }
        assertTrue(exists(0));assertEquals(listOf("0:sealed","1:active"),states())
        assertEquals(listOf("0","0","0"),floors())
        assertTrue(Retention.reclaim(source,topic))
    }

    @Test
    fun `missing boundary metadata refuses removal rather than assuming an empty partition`() {
        eligible()
        database.execute("DELETE FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id} AND window_id=0 AND partition_id=2")
        assertThrows(IllegalStateException::class.java) { Retention.reclaim(source,topic) }
        assertTrue(exists(0));assertEquals(listOf("0:sealed","1:active"),states())
        database.execute("INSERT INTO jpgmq.window_partition_ends VALUES (${topic.id},0,2,0)")
        assertTrue(Retention.reclaim(source,topic))
    }

    @Test
    fun `unfinished job metadata protects its source even if a malformed frontier claims coverage`() {
        publish(0,"a","A");rotate(1);expire()
        val job=Compaction.prepare(source,topic)!!
        // Fault injection: the normal protocol cannot publish F while leaving this job ready.
        database.execute("UPDATE jpgmq.compaction_frontiers SET next_offset=1 WHERE topic_id=${topic.id} AND partition_id=0")
        assertFalse(Retention.reclaim(source,topic));assertTrue(exists(0))
        database.execute("UPDATE jpgmq.compaction_frontiers SET next_offset=0 WHERE topic_id=${topic.id} AND partition_id=0")
        transaction { Compaction.publish(it,topic,job) }
        assertTrue(Retention.reclaim(source,topic))
    }

    @ParameterizedTest
    @ValueSource(booleans=[false,true])
    fun `interrupted detach finalizes without losing compacted replay`(terminate: Boolean) {
        eligible()
        source.connection.use { old ->
            old.autoCommit=false
            sql(old,"SELECT count(*) FROM jpgmq.topic_${topic.id}")
            Executors.newSingleThreadExecutor().use { workers ->
                val cleanup=workers.submit<Boolean> { Retention.reclaim(named("detaching-base"),topic) }
                try {
                    await("pending detach") { pending() }
                    awaitBlocked("detaching-base",pid(old))
                    val detacher=activePid("detaching-base","CONCURRENTLY")
                    assertFalse(query(old,"SELECT mode FROM pg_locks WHERE pid=$detacher AND relation='jpgmq.topic_${topic.id}'::regclass").contains("AccessExclusiveLock"))
                    assertEquals(listOf(1L),read(0).map { it.offset })
                    publish(0,"new","N")
                    assertEquals(listOf(1L,2L),read(0).map { it.offset })
                    assertFalse(Retention.reclaim(source,topic))
                    database.executeAsAdmin("SELECT pg_${if (terminate) "terminate_backend" else "cancel_backend"}($detacher)")
                    assertThrows(ExecutionException::class.java) { cleanup.get(10,TimeUnit.SECONDS) }
                    assertTrue(pending())
                } finally { old.rollback() }
            }
        }
        assertTrue(Retention.reclaim(source,topic))
        assertFalse(exists(0));assertFalse(pending())
        assertEquals(listOf(1L,2L),read(0).map { it.offset })
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `a reader of the prepublication view completes before its raw source is detached`() {
        publish(0,"a","old");publish(0,"a","A");publish(0,"b",null)
        rotate(1);expire()
        source.connection.use { old ->
            old.autoCommit=false
            old.prepareStatement(readSql(topic.id,true)).use { statement ->
                statement.fetchSize=1
                statement.setInt(1,0);statement.setLong(2,0);statement.setInt(3,10);statement.setInt(4,0);statement.setLong(5,1024);statement.setBoolean(6,true)
                statement.setLong(7,0)
                statement.executeQuery().use { rows ->
                    assertTrue(rows.next());assertEquals(0L,rows.getLong(1))
                    drain()
                    Executors.newSingleThreadExecutor().use { workers ->
                        val cleanup=workers.submit<Boolean> { Retention.reclaim(named("old-reader-cleanup"),topic) }
                        try {
                            await("pending detach") { pending() }
                            awaitBlocked("old-reader-cleanup",pid(old))
                            assertEquals(listOf(1L,2L),buildList { while(rows.next()) add(rows.getLong(1)) })
                            assertEquals(listOf(1L,2L),read(0).map { it.offset })
                            old.commit()
                            assertTrue(cleanup.get(10,TimeUnit.SECONDS))
                        } finally { old.rollback() }
                    }
                }
            }
        }
        assertFalse(exists(0));assertNull(read(0).last().value)
    }

    @Test
    fun `older cleanup never waits on a later compactor control row and rotation remains independent`() {
        eligible()
        publish(0,"a","new");rotate(2);expire()
        transaction { StorageWindows.provision(it,topic,3) }
        source.connection.use { old ->
            old.autoCommit=false;sql(old,"SELECT count(*) FROM jpgmq.topic_${topic.id}")
            Executors.newFixedThreadPool(2).use { workers ->
                val cleanup=workers.submit<Boolean> { Retention.reclaim(named("older-window"),topic) }
                try {
                    await("pending older detach") { pending() }
                    awaitBlocked("older-window",pid(old))
                    val compacting=workers.submit<CompactionJob?> { Compaction.compact(source,topic) }
                    assertEquals(1L,compacting.get(10,TimeUnit.SECONDS)!!.window)
                    transaction { StorageWindows.activate(it,topic,3) }
                    publish(1,"active","P")
                    assertEquals("new",String(read(0).single().value!!))
                    assertEquals("P",String(read(1).single().value!!))
                    old.commit()
                    assertTrue(cleanup.get(10,TimeUnit.SECONDS))
                } finally { old.rollback() }
            }
        }
        assertTrue(Retention.reclaim(source,topic))
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `concurrent maintenance shares the same window gate and cannot leapfrog a locked oldest source`() {
        repeat(4) { index -> publish(index%3,"k$index","V");rotate(index+1L);expire();drain() }
        source.connection.use { gate ->
            gate.autoCommit=false;sql(gate,"SELECT 1 FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND window_id=0 FOR UPDATE")
            assertFalse(Retention.reclaim(source,topic))
            assertTrue((0L..3L).all(::exists))
            gate.rollback()
        }
        val start=CyclicBarrier(6)
        Executors.newFixedThreadPool(6).use { workers ->
            val jobs=List(6) { workers.submit(Callable { start.await(10,TimeUnit.SECONDS);(1..10).count { Retention.reclaim(source,topic) } }) }
            assertEquals(4,jobs.sumOf { it.get(20,TimeUnit.SECONDS) })
        }
        assertEquals(4,states().count { it.endsWith(":reclaimed") })
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `lost DDL connection and failed drop resume from durable eligibility`() {
        eligible()
        var count=0
        val failed=object : DataSource by source {
            override fun getConnection(): Connection { if (++count==2) throw SQLException("lost DDL connection","08006");return source.connection }
        }
        assertThrows(SQLException::class.java) { Retention.reclaim(failed,topic) }
        assertEquals(listOf("0:reclaiming","1:active"),states());assertTrue(exists(0))
        database.executeAsAdmin("""
            CREATE FUNCTION public.reject_drop() RETURNS event_trigger LANGUAGE plpgsql AS ${'$'}${'$'} BEGIN RAISE EXCEPTION 'drop failed' USING ERRCODE='23514'; END ${'$'}${'$'};
            CREATE EVENT TRIGGER reject_drop ON ddl_command_start WHEN TAG IN ('DROP TABLE') EXECUTE FUNCTION public.reject_drop()
        """.trimIndent())
        assertEquals("23514",assertThrows(SQLException::class.java) { Retention.reclaim(source,topic) }.sqlState)
        assertTrue(exists(0))
        assertEquals(listOf("0"),database.query("SELECT count(*) FROM pg_inherits WHERE inhrelid='jpgmq.topic_${topic.id}_w0'::regclass"))
        database.executeAsAdmin("DROP EVENT TRIGGER reject_drop;DROP FUNCTION public.reject_drop()")
        assertTrue(Retention.reclaim(source,topic))
        assertEquals(listOf(1L),read(0).map { it.offset })
    }

    @Test
    fun `drop completion rollback and already missing table recovery retain base contents`() {
        eligible()
        database.execute("""
            CREATE FUNCTION public.reject_completion() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'} BEGIN RAISE EXCEPTION 'completion failed'; END ${'$'}${'$'};
            CREATE TRIGGER reject_completion BEFORE UPDATE ON jpgmq.storage_windows FOR EACH ROW WHEN (NEW.state='reclaimed') EXECUTE FUNCTION public.reject_completion()
        """.trimIndent())
        assertThrows(SQLException::class.java) { Retention.reclaim(source,topic) }
        assertTrue(exists(0)) // Transactional DROP was rolled back with completion metadata.
        assertEquals(listOf("0:reclaiming","1:active"),states())
        database.execute("DROP TRIGGER reject_completion ON jpgmq.storage_windows;DROP TABLE jpgmq.topic_${topic.id}_w0")
        assertTrue(Retention.reclaim(source,topic))
        assertEquals(listOf(1L),read(0).map { it.offset })
    }

    @ParameterizedTest
    @ValueSource(booleans=[false,true])
    fun `lost commit responses at eligibility and completion are recoverable without changing group positions`(completion: Boolean) {
        eligible()
        var commits=0
        // Each reclaim borrows its guard first; only its commit responses are faulted.
        val fault=object : DataSource by source {
            override fun getConnection(): Connection {
                val connection=source.connection
                return Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args ->
                    val result=invoke(connection,method,args)
                    if (method.name=="commit" && ++commits==(if (completion) 2 else 1)) throw SQLException("commit response lost","08006")
                    result
                } as Connection
            }
        }
        assertThrows(SQLException::class.java) { Retention.reclaim(fault,topic) }
        assertEquals(listOf("0:${if(completion) "reclaimed" else "reclaiming"}","1:active"),states())
        assertEquals(!completion,Retention.reclaim(source,topic))
        assertFalse(exists(0));assertEquals(listOf(1L),read(0).map { it.offset })
        assertEquals(listOf("0","0","0"),floors())
    }

    @Test
    fun `unrelated compacted and noncompacted topics retain their separate replay policies`() {
        eligible()
        val plain=transaction { Jpgmq.createTopic(it,TopicConfig("plain",1,retention=Duration.ofHours(1))) }
        Publisher(source,plain).publish(PublishRecord(byteArrayOf(1)))
        transaction { StorageWindows.provision(it,plain,1) };transaction { StorageWindows.activate(it,plain,1) };expire(plain)
        assertTrue(Retention.reclaim(source,plain));assertTrue(Retention.reclaim(source,topic))
        assertEquals(listOf("1"),database.query("SELECT next_offset FROM jpgmq.replay_floors WHERE topic_id=${plain.id}"))
        assertEquals(listOf("0","0","0"),floors())
        assertEquals(listOf(1L),read(0).map { it.offset })
    }

    @Test
    fun `duplicate preparer paused before source access cannot invalidate an already reclaimed published job`() {
        publish(0,"a","old");publish(0,"a","A");rotate(1);expire()
        val paused=CountDownLatch(1)
        val release=CountDownLatch(1)
        val delayed=object : DataSource by source {
            override fun getConnection(): Connection {
                val connection=source.connection
                return Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args ->
                    if(method.name=="prepareStatement" && (args?.firstOrNull() as? String)?.startsWith("WITH prefix")==true) {
                        paused.countDown();assertTrue(release.await(10,TimeUnit.SECONDS))
                    }
                    invoke(connection,method,args)
                } as Connection
            }
        }
        Executors.newSingleThreadExecutor().use { worker ->
            val stale=worker.submit<CompactionJob?> { Compaction.prepare(delayed,topic) }
            try {
                assertTrue(paused.await(10,TimeUnit.SECONDS))
                val completed=Compaction.compact(source,topic)!!
                assertTrue(Retention.reclaim(source,topic))
                release.countDown()
                val failure=assertThrows(ExecutionException::class.java) { stale.get(10,TimeUnit.SECONDS) }
                assertEquals("42P01",assertInstanceOf(SQLException::class.java,failure.cause).sqlState)
                assertFalse(transaction { Compaction.publish(it,topic,completed) })
                assertNull(Compaction.prepare(source,topic))
                assertEquals(listOf(1L),read(0).map { it.offset })
            } finally { release.countDown() }
        }
    }

    private fun eligible() { publish(0,"a","old");publish(0,"a","A");rotate(1);expire();drain() }
    private fun drain() { var jobs=0;while (Compaction.compact(source,topic)!=null) check(++jobs<100) }
    private fun publish(partition: Int,key: String,value: String?) = Publisher(source,topic).publish(PublishRecord(value?.toByteArray(),key.toByteArray(),partition=partition))
    private fun rotate(window: Long) { transaction { StorageWindows.provision(it,topic,window) };transaction { StorageWindows.activate(it,topic,window) } }
    private fun expire(target: Topic=topic) = database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${target.id} AND state='sealed'")
    private fun states() = database.query("SELECT window_id||':'||state FROM jpgmq.storage_windows WHERE topic_id=${topic.id} ORDER BY window_id")
    private fun floors() = database.query("SELECT next_offset FROM jpgmq.replay_floors WHERE topic_id=${topic.id} ORDER BY partition_id")
    private fun read(partition: Int) = PartitionReader(source,topic).use { it.read(partition,0,ReadLimits(10000,64L*1024*1024)).records }
    private fun exists(window: Long) = database.query("SELECT to_regclass('jpgmq.topic_${topic.id}_w$window') IS NOT NULL").single()=="t"
    private fun pending() = database.query("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass AND inhdetachpending").single()!="0"
    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { sql(this,"SET application_name='$name'") }
    }
    private fun activePid(name: String,sql: String) = database.query("SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND state='active' AND query LIKE '%$sql%'").single().toInt()
    private fun awaitBlocked(name: String,blocker: Int) = await("$name blocked on $blocker") {
        database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single()!="0"
    }
    private fun await(message: String,condition: ()->Boolean) {
        val until=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
        while(System.nanoTime()<until) { if(condition())return;Thread.yield() }
        fail<Unit>(message)
    }
    private fun <T> transaction(ds: DataSource=source,action: (Connection)->T): T = ds.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } }
        catch(error: Throwable) { try { connection.rollback() } catch(rollback: Throwable) { error.addSuppressed(rollback) };throw error }
    }
    private fun pid(connection: Connection) = query(connection,"SELECT pg_backend_pid()").single().toInt()
    private fun sql(connection: Connection,sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection,sql: String): List<String> = connection.createStatement().use { it.executeQuery(sql).use { rows -> buildList { while(rows.next())add(rows.getString(1)) } } }
    private fun invoke(connection: Connection,method: java.lang.reflect.Method,args: Array<out Any?>?): Any? =
        try { method.invoke(connection,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
}
