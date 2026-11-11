package jpgmq

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class BootstrapIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val consumers=mutableListOf<Consumer>()
    private val group=GroupConfig("view",lease=Duration.ofDays(1))

    @BeforeEach
    fun initialize() {
        database=TestDatabase();source=database.dataSource();Jpgmq.initialize(source)
        topic=transaction { Jpgmq.createTopic(it,TopicConfig("state",2,true,Duration.ofHours(1))) }
    }

    @AfterEach
    fun cleanup() {
        try {
            consumers.forEach { try { it.close() } catch (error: ConsumerFailedException) { assertNotNull(it.failure,error.toString()) } }
        } finally { if(::database.isInitialized)database.close() }
    }

    @Test
    fun `a cursor reaching a captured end alone is not proof of reconstructed state`() {
        publish("a","A");publish("b","B");rotate(1);drain()
        val target=2L
        publish("a","A2");publish("b","B2");rotate(2);drain();reclaim()
        Consumer(source,topic,GroupConfig("ordinary",InitialOffset.EARLIEST)).use { consumer ->
            val batch=consumer.poll(maxRecords=1,wait=Duration.ZERO)
            assertTrue(batch.nextOffsets.getValue(0)>=target)
            assertEquals(listOf("a"),batch.records.map { String(it.key!!) })
            assertFalse(batch.records.any { String(it.key!!) == "b" })
            assertTrue(batch.bootstrapCompletions.isEmpty())
            assertTrue(consumer.bootstrapProgress().isEmpty())
        }
    }

    @Test
    fun `explicit bootstrap resets an old continuation cursor and preserves binary metadata below it`() {
        val key=byteArrayOf(0,-1)
        val headers=listOf(Header("x\u0000",byteArrayOf(-1)),Header("x\u0000",byteArrayOf()))
        Publisher(source,topic).publish(PublishRecord(byteArrayOf(0,-128),key,headers,0))
        val original=PartitionReader(source,topic).use { it.read(0,0).records.single() }
        rotate(1);drain();reclaim()
        Consumer(source,topic,group).use { assertTrue(it.poll(wait=Duration.ZERO).records.isEmpty()) }
        assertEquals(listOf("0:1","1:0"),positions())
        val consumer=start()
        assertEquals(mapOf(0 to 1L,1 to 0L),consumer.bootstrapProgress().mapValues { it.value.targetOffset })
        assertTrue(consumer.bootstrapProgress().values.all { !it.complete && !it.expired && it.validUntil!=null })
        val records=finish(consumer)
        val actual=records.single()
        assertEquals(0L,actual.offset);assertArrayEquals(key,actual.key);assertArrayEquals(original.value,actual.value)
        assertEquals(headers,actual.headers);assertEquals(original.appendedAt,actual.appendedAt)
        assertTrue(consumer.bootstrapProgress().values.all { it.complete })
        assertEquals(listOf("0:1","1:0"),positions())
    }

    @Test
    fun `empty bootstrap needs an explicit completion commit even when every cursor equals its target`() {
        val consumer=start()
        assertTrue(consumer.bootstrapProgress().values.none { it.complete })
        val empty=consumer.poll(wait=Duration.ZERO)
        assertTrue(empty.records.isEmpty());assertEquals(setOf(0,1),empty.bootstrapCompletions)
        assertEquals(mapOf(0 to 0L,1 to 0L),empty.nextOffsets)
        assertTrue(consumer.bootstrapProgress().values.none { it.complete })
        assertThrows(IllegalStateException::class.java) { consumer.poll(wait=Duration.ZERO) }
        consumer.commit(empty)
        assertTrue(consumer.bootstrapProgress().values.all { it.complete })
        consumer.commit(empty)
        assertTrue(consumer.poll(wait=Duration.ZERO).bootstrapCompletions.isEmpty())
    }

    @Test
    fun `a fixed boundary retains required old keys while publishing continues beyond it`() {
        publish("a","A");publish("b","B");publish("gone","G");publish("gone",null)
        rotate(1);drain();reclaim()
        val consumer=start()
        assertEquals(4L,consumer.bootstrapProgress().getValue(0).targetOffset)
        publish("a","A2");publish("b",null);publish("gone","back");rotate(2)
        assertNull(Compaction.compact(source,topic)) // Already folded to B; cannot replace pre-B representatives.
        val state=mutableMapOf<String,String>()
        val records=finish(consumer,1) { apply(state,it) }
        assertEquals(listOf(0L,1L,3L),records.filter { it.partition==0 }.map { it.offset })
        assertEquals(mapOf("a" to "A","b" to "B"),state)
        drain();reclaim()
        val continuation=consumer.poll(wait=Duration.ZERO)
        apply(state,continuation.records);consumer.commit(continuation)
        assertEquals(mapOf("a" to "A2","gone" to "back"),state)
        assertEquals(listOf(4L,5L,6L),continuation.records.map { it.offset })
    }

    @Test
    fun `compaction can publish between polls and reclaim already covered sources during bootstrap`() {
        Publisher(source,topic).publish(List(1100) { PublishRecord(it.toString().toByteArray(),"hot".toByteArray(),partition=0) })
        rotate(1)
        val consumer=start()
        val state=mutableMapOf<String,String>()
        val first=consumer.poll(maxRecords=1,wait=Duration.ZERO)
        assertEquals(0L,first.records.single().offset);apply(state,first.records);consumer.commit(first)
        assertEquals(1000L,Compaction.compact(source,topic)!!.targetOffset)
        val middle=consumer.poll(maxRecords=1,wait=Duration.ZERO)
        // Fair polling may acknowledge the empty partition in the same batch.
        assertEquals(999L,middle.records.single().offset);apply(state,middle.records);consumer.commit(middle)
        assertEquals(1100L,Compaction.compact(source,topic)!!.targetOffset)
        assertTrue(Retention.reclaim(source,topic))
        assertFalse(consumer.bootstrapProgress().getValue(0).complete)
        finish(consumer,1) { apply(state,it) }
        assertEquals(mapOf("hot" to "1099"),state)
        assertEquals(listOf("0:1100","1:0"),positions())
        assertEquals(listOf("0","0"),database.query("SELECT next_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
    }

    @Test
    fun `record and byte deferral cannot certify EOF for an undelivered oversized partition`() {
        Publisher(source,topic).publish(listOf(PublishRecord(ByteArray(5),byteArrayOf(1),partition=0),PublishRecord(ByteArray(4096),byteArrayOf(2),partition=1)))
        val consumer=start()
        val first=consumer.poll(maxRecords=10,maxBytes=20,wait=Duration.ZERO)
        assertEquals(listOf(0),first.records.map { it.partition });assertEquals(setOf(0),first.bootstrapCompletions)
        consumer.commit(first)
        assertFalse(consumer.bootstrapProgress().getValue(1).complete)
        assertEquals(listOf("0:1","1:0"),positions())
        val second=consumer.poll(maxRecords=10,maxBytes=20,wait=Duration.ZERO)
        assertEquals(4096,second.records.single().value!!.size);assertEquals(setOf(1),second.bootstrapCompletions)
        consumer.commit(second)
        assertTrue(consumer.bootstrapProgress().values.all { it.complete })
    }

    @Test
    fun `sparse trailing gaps need a bounded empty scan and do not infer progress from record counts`() {
        repeat(3) { publish("k$it","V") }
        database.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE record_offset=1;UPDATE jpgmq.partition_offsets SET next_offset=10 WHERE partition_id=0")
        val consumer=start()
        val first=consumer.poll(maxRecords=1,wait=Duration.ZERO);assertEquals(0L,first.records.single().offset);consumer.commit(first)
        val second=consumer.poll(maxRecords=1,wait=Duration.ZERO);assertEquals(2L,second.records.single().offset);consumer.commit(second)
        assertFalse(consumer.bootstrapProgress().getValue(0).complete)
        assertEquals("0:3",positions().first())
        val eof=consumer.poll(wait=Duration.ZERO)
        assertTrue(eof.records.isEmpty());assertEquals(setOf(0),eof.bootstrapCompletions);assertEquals(10L,eof.nextOffsets.getValue(0))
        consumer.commit(eof)
        assertTrue(consumer.bootstrapProgress().values.all { it.complete })
        assertEquals("0:10",positions().first())
    }

    @Test
    fun `continuous arrivals and repeated hot key updates cannot move the completion target`() {
        repeat(30) { publish("k$it","V$it") };rotate(1)
        val consumer=start()
        val target=consumer.bootstrapProgress().getValue(0).targetOffset
        val state=mutableMapOf<String,String>()
        var polls=0
        while(consumer.bootstrapProgress().values.any { !it.complete }) {
            publish("k0","later-${polls}");rotate(++polls+1L)
            drain();reclaim()
            val batch=consumer.poll(maxRecords=1,wait=Duration.ZERO)
            apply(state,batch.records);consumer.commit(batch)
            assertEquals(target,consumer.bootstrapProgress().getValue(0).targetOffset)
            assertTrue(polls<=32)
        }
        assertEquals(30,state.size);assertEquals("V0",state["k0"])
        assertTrue(database.query("SELECT next_offset FROM jpgmq.partition_offsets WHERE partition_id=0").single().toLong()>target)
    }

    @Test
    fun `restart requires explicit materialized state recovery and a lost state rebuild starts at zero`() {
        repeat(4) { publish("k$it","V$it") };rotate(1);drain();reclaim()
        val state=mutableMapOf<String,String>()
        val first=start()
        val batch=first.poll(maxRecords=1,wait=Duration.ZERO);apply(state,batch.records);first.commit(batch);first.close()
        assertThrows(IllegalStateException::class.java) { Consumer(source,topic,group) }
        val resumed=resume()
        val rest=finish(resumed,1) { apply(state,it) }
        assertFalse(rest.any { it.partition==0 && it.offset==0L });assertEquals(4,state.size)
        resumed.close()
        publish("new","N")
        val restarted=start()
        assertEquals(5L,restarted.bootstrapProgress().getValue(0).targetOffset)
        val rebuilt=mutableMapOf<String,String>();finish(restarted) { apply(rebuilt,it) }
        assertEquals(5,rebuilt.size);assertEquals("V0",rebuilt["k0"])
    }

    @Test
    fun `reassignment rejects stale batches and resumes every partition from durable bootstrap progress`() {
        repeat(3) { publish("a$it","A",0);publish("b$it","B",1) }
        val a=start();val stale=a.poll(wait=Duration.ZERO)
        val b=resume()
        assertThrows(OwnershipLostException::class.java) { a.commit(stale) }
        assertTrue(a.bootstrapProgress().values.none { it.complete })
        val one=a.poll(wait=Duration.ZERO);val two=b.poll(wait=Duration.ZERO)
        assertEquals(6,one.records.size+two.records.size)
        a.commit(one);b.commit(two)
        assertTrue(a.bootstrapProgress().values.all { it.complete })
        assertEquals(listOf("0:3","1:3"),positions())
    }

    @Test
    fun `expired disconnected membership cannot complete a batch and new membership explicitly resumes`() {
        publish("a","A");publish("b","B")
        val offline=AtomicBoolean()
        val ds=object : DataSource by source {
            override fun getConnection(): Connection { if(offline.get())throw SQLException("database unreachable","08006");return source.connection }
        }
        val a=start(ds)
        val partial=a.poll(maxRecords=1,wait=Duration.ZERO);a.commit(partial)
        val pending=a.poll(wait=Duration.ZERO)
        offline.set(true)
        assertThrows(ConsumerCommitException::class.java) { a.commit(pending) }
        assertThrows(ConsumerFailedException::class.java) { a.close() }
        offline.set(false)
        assertThrows(IllegalStateException::class.java) { Consumer(source,topic,group) }
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second'")
        val b=resume()
        val rest=finish(b)
        assertEquals(listOf(1L),rest.filter { it.partition==0 }.map { it.offset })
        assertNotEquals(a.memberId,b.memberId)
        assertTrue(b.bootstrapProgress().values.all { it.complete })
    }

    @Test
    fun `simultaneous bootstrap starts have only one active winner and do not reset its progress`() {
        publish("a","A")
        val barrier=CyclicBarrier(2)
        Executors.newFixedThreadPool(2).use { workers ->
            val attempts=List(2) { workers.submit<Consumer?> {
                barrier.await(10,TimeUnit.SECONDS)
                try { Consumer.bootstrap(source,topic,group) } catch (_: IllegalStateException) { null }
            } }
            val winners=attempts.mapNotNull { it.get(15,TimeUnit.SECONDS) }
            assertEquals(1,winners.size);consumers.addAll(winners)
            assertEquals(listOf("1"),database.query("SELECT count(*) FROM jpgmq.group_members"))
            finish(winners.single())
        }
    }

    @Test
    fun `bootstrap capture waits for publication then samples fresh committed heads`() {
        publish("a","A");rotate(1)
        val ready=Compaction.prepare(source,topic)!!
        source.connection.use { publishing ->
            publishing.autoCommit=false;Compaction.publish(publishing,topic,ready)
            Executors.newSingleThreadExecutor().use { worker ->
                val bootstrap=worker.submit<Consumer> { Consumer.bootstrap(named("starting-bootstrap"),topic,group) }
                try {
                    awaitBlocked("starting-bootstrap",pid(publishing))
                    publish("new","N") // Bootstrap never locks producer heads or the active-window gate.
                    publishing.commit()
                    val consumer=bootstrap.get(10,TimeUnit.SECONDS).also(consumers::add)
                    assertEquals(2L,consumer.bootstrapProgress().getValue(0).targetOffset)
                    assertEquals(2,finish(consumer).size)
                } finally { publishing.rollback() }
            }
        }
    }

    @Test
    fun `capture excludes a pending producer without waiting and its later record remains continuation`() {
        publish("a","A")
        val pending=CountDownLatch(1);val release=CountDownLatch(1)
        val ds=faultSource { target,method,args ->
            if(method.name=="commit") { pending.countDown();assertTrue(release.await(10,TimeUnit.SECONDS)) }
            invoke(target,method,args)
        }
        Executors.newSingleThreadExecutor().use { worker ->
            val publication=worker.submit<PublishedRecord> { Publisher(ds,topic).publish(PublishRecord("B".toByteArray(),"b".toByteArray(),partition=0)) }
            try {
                assertTrue(pending.await(10,TimeUnit.SECONDS))
                val consumer=start()
                assertEquals(1L,consumer.bootstrapProgress().getValue(0).targetOffset)
                release.countDown();assertEquals(1L,publication.get(10,TimeUnit.SECONDS).offset)
                assertEquals(listOf(0L),finish(consumer).filter { it.partition==0 }.map { it.offset })
                val next=consumer.poll(wait=Duration.ZERO);assertEquals(1L,next.records.single().offset);consumer.commit(next)
            } finally { release.countDown() }
        }
    }

    @Test
    fun `bootstrap initiation rolls back and prepared preexisting jobs remain safe under its committed cap`() {
        publish("a","A");rotate(1)
        val ready=Compaction.prepare(source,topic)!!
        val definition=transaction { ConsumerGroups.create(it,topic,group) }
        source.connection.use { capture ->
            capture.autoCommit=false;GroupProgress.beginBootstrap(capture,definition)
            assertEquals(listOf("true","true"),database.query("SELECT (bootstrap_target IS NULL)::text FROM jpgmq.group_assignments ORDER BY partition_id"))
            capture.rollback()
            assertEquals(listOf("true","true"),database.query("SELECT (next_offset IS NULL)::text FROM jpgmq.group_assignments ORDER BY partition_id"))
            GroupProgress.beginBootstrap(capture,definition)
            publish("later","L");rotate(2)
            capture.commit()
        }
        assertTrue(transaction { Compaction.publish(it,topic,ready) })
        assertNull(Compaction.compact(source,topic))
        val consumer=resume();assertEquals(1,finish(consumer).size)
        drain();val next=consumer.poll(wait=Duration.ZERO);assertEquals(1L,next.records.single().offset);consumer.commit(next)
    }

    @Test
    fun `reset explicitly aborts selected bootstrap partitions and releases only their caps`() {
        publish("a","A",0);publish("b","B",1)
        val a=start();a.close()
        val reset=transaction { Jpgmq.resetOffsets(it,group.name,setOf(0),InitialOffset.LATEST) }
        assertEquals(mapOf(0 to 1L),reset)
        assertEquals(listOf("0:true:false","1:false:false"),database.query("SELECT partition_id||':'||(bootstrap_target IS NULL)::text||':'||bootstrap_complete::text FROM jpgmq.group_assignments ORDER BY partition_id"))
        publish("a","A2",0);publish("b","B2",1);rotate(1)
        val p0=Compaction.compact(source,topic)!!;assertEquals(0,p0.partition);assertEquals(2L,p0.targetOffset)
        val p1=Compaction.compact(source,topic)!!;assertEquals(1,p1.partition);assertEquals(1L,p1.targetOffset)
        assertNull(Compaction.compact(source,topic))
        assertThrows(IllegalArgumentException::class.java) { Consumer.resumeBootstrap(source,topic,group) }
        val restarted=start();assertEquals(2,restarted.bootstrapProgress().size);finish(restarted)
    }

    @Test
    fun `a slower bootstrap in another group keeps its own boundary after an earlier group completes`() {
        publish("a","A")
        val early=start()
        publish("a","B")
        val later=Consumer.bootstrap(source,topic,GroupConfig("later")).also(consumers::add)
        rotate(1);drain()
        assertEquals(listOf("1","0"),database.query("SELECT next_offset FROM jpgmq.compaction_frontiers ORDER BY partition_id"))
        finish(early)
        drain()
        assertEquals(listOf("2","0"),database.query("SELECT next_offset FROM jpgmq.compaction_frontiers ORDER BY partition_id"))
        assertEquals("B",String(finish(later).single().value!!))
    }

    @Test
    fun `completion commits are atomic and an ordinary cursor commit cannot skip a bootstrap prefix`() {
        publish("a","A",0);publish("b","B",1)
        val consumer=start()
        val member=GroupMember(database.query("SELECT id FROM jpgmq.consumer_groups WHERE name='view'").single().toLong(),consumer.memberId)
        val generations=database.query("SELECT partition_id||':'||generation FROM jpgmq.group_assignments ORDER BY partition_id").associate { val(p,g)=it.split(':');p.toInt() to g.toLong() }
        assertThrows(IllegalArgumentException::class.java) { transaction { GroupProgress.commit(it,member,mapOf(0 to OffsetCommit(generations.getValue(0),1))) } }
        assertTrue(consumer.bootstrapProgress().values.none { it.complete })
        val batch=consumer.poll(wait=Duration.ZERO)
        database.execute("""
            CREATE FUNCTION public.reject_bootstrap_commit() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'} BEGIN RAISE EXCEPTION 'completion failed' USING ERRCODE='23514'; END ${'$'}${'$'};
            CREATE TRIGGER reject_bootstrap_commit BEFORE UPDATE ON jpgmq.group_assignments FOR EACH ROW
            WHEN (NEW.partition_id=1 AND NEW.bootstrap_complete) EXECUTE FUNCTION public.reject_bootstrap_commit()
        """.trimIndent())
        val error=assertThrows(ConsumerCommitException::class.java) { consumer.commit(batch) }
        assertEquals(ConsumerCommitOutcome.NOT_COMMITTED,error.outcome)
        assertEquals(listOf("0:0","1:0"),positions())
        assertEquals(listOf("false","false"),database.query("SELECT bootstrap_complete::text FROM jpgmq.group_assignments ORDER BY partition_id"))
        consumer.closeFailure()
        database.execute("DROP TRIGGER reject_bootstrap_commit ON jpgmq.group_assignments")
        finish(resume())
    }

    @Test
    fun `ambiguous empty completion commit is inspected durably instead of automatically retried`() {
        val arm=AtomicBoolean()
        val ds=object : DataSource by source {
            override fun getConnection(): Connection {
                val connection=source.connection
                var completing=false
                return proxy(connection) { target,method,args ->
                    if(method.name=="prepareStatement" && (args?.firstOrNull() as? String)?.contains("bootstrap_complete=a.bootstrap_complete")==true)completing=true
                    val result=invoke(target,method,args)
                    if(arm.get() && completing && method.name=="commit")throw SQLException("lost commit response","08006")
                    result
                }
            }
        }
        val a=start(ds);val batch=a.poll(wait=Duration.ZERO)
        arm.set(true)
        val error=assertThrows(ConsumerCommitException::class.java) { a.commit(batch) }
        assertEquals(ConsumerCommitOutcome.UNKNOWN,error.outcome)
        a.closeFailure()
        assertEquals(listOf("true","true"),database.query("SELECT bootstrap_complete::text FROM jpgmq.group_assignments ORDER BY partition_id"))
        val b=resume();assertTrue(b.bootstrapProgress().values.all { it.complete })
        publish("new","N");val next=b.poll(wait=Duration.ZERO);assertEquals(0L,next.records.single().offset);b.commit(next)
    }

    @Test
    fun `maximum exclusive end and constraint boundaries remain valid`() {
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=9223372036854775806 WHERE partition_id=0")
        publish("last","L")
        val consumer=start()
        assertEquals(Long.MAX_VALUE,consumer.bootstrapProgress().getValue(0).targetOffset)
        val batch=consumer.poll(wait=Duration.ZERO)
        assertEquals(Long.MAX_VALUE-1,batch.records.single().offset);consumer.commit(batch)
        finish(consumer)
        assertTrue(consumer.bootstrapProgress().values.all { it.complete })
        assertThrows(SQLException::class.java) { database.execute("UPDATE jpgmq.group_assignments SET bootstrap_target=NULL WHERE partition_id=0") }
    }

    @Test
    fun `invalid starts preserve active consumers and do not bootstrap noncompacted or unrelated groups`() {
        val normal=Consumer(source,topic,group).also(consumers::add)
        assertThrows(IllegalStateException::class.java) { Consumer.bootstrap(source,topic,group) }
        assertTrue(normal.bootstrapProgress().isEmpty())
        assertThrows(IllegalArgumentException::class.java) { Consumer.resumeBootstrap(source,topic,GroupConfig("absent")) }
        val plain=transaction { Jpgmq.createTopic(it,TopicConfig("plain",1)) }
        assertThrows(IllegalArgumentException::class.java) { Consumer.bootstrap(source,plain,GroupConfig("plain")) }
        assertEquals(listOf("view"),database.query("SELECT name FROM jpgmq.consumer_groups ORDER BY name"))
    }

    @Test
    fun `bootstrap needs only schema owner privileges and default PostgreSQL without extensions`() {
        TestDatabase().use { app ->
            val ds=app.dataSource()
            app.execute("CREATE SCHEMA jpgmq;REVOKE CREATE ON DATABASE ${app.name} FROM ${app.name}")
            assertEquals(listOf("false"),app.query("SELECT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)::text FROM pg_roles WHERE rolname=current_user"))
            assertEquals(listOf("false"),app.query("SELECT has_database_privilege(current_user,current_database(),'CREATE')::text"))
            Jpgmq.initialize(ds)
            assertEquals(listOf("plpgsql"),app.query("SELECT extname FROM pg_extension ORDER BY extname"))
            val t=transaction(ds) { Jpgmq.createTopic(it,TopicConfig("app",1,true,Duration.ofMillis(1))) }
            Publisher(ds,t).publish(PublishRecord("A".toByteArray(),"a".toByteArray()))
            transaction(ds) { StorageWindows.provision(it,t,1) };transaction(ds) { StorageWindows.activate(it,t,1) }
            app.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE state='sealed'")
            Consumer.bootstrap(ds,t,GroupConfig("app")).use { c ->
                assertEquals(setOf(0),c.renewBootstrap().keys)
                Compaction.compact(ds,t);assertTrue(Retention.reclaim(ds,t))
                val batch=c.poll(wait=Duration.ZERO);assertEquals("A",String(batch.records.single().value!!));c.commit(batch)
                assertTrue(c.bootstrapProgress().values.all { it.complete })
            }
        }
    }

    @Test
    fun `query and connection overhead is bounded and no connection survives application processing`() {
        repeat(4) { publish("k$it","V") }
        val statements=AtomicInteger();val open=AtomicInteger();val peak=AtomicInteger()
        val measured=object : DataSource by source {
            override fun getConnection(): Connection {
                val connection=source.connection
                peak.accumulateAndGet(open.incrementAndGet(),::maxOf)
                val closed=AtomicBoolean()
                return proxy(connection) { target,method,args ->
                    if(method.name=="prepareStatement" || method.name=="createStatement")statements.incrementAndGet()
                    try { invoke(target,method,args) } finally { if(method.name=="close" && closed.compareAndSet(false,true))open.decrementAndGet() }
                }
            }
        }
        val consumer=start(measured)
        val startup=statements.getAndSet(0)
        val first=consumer.poll(maxRecords=1,wait=Duration.ZERO)
        val firstPoll=statements.getAndSet(0);assertEquals(0,open.get())
        consumer.commit(first);val partialCommit=statements.getAndSet(0);assertEquals(0,open.get())
        val second=consumer.poll(wait=Duration.ZERO);val nextPoll=statements.getAndSet(0)
        consumer.commit(second);val completionCommit=statements.getAndSet(0)
        assertEquals(0,open.get());assertEquals(1,peak.get())
        assertTrue(firstPoll<25 && nextPoll<25 && completionCommit<25)
        java.nio.file.Files.createDirectories(java.nio.file.Path.of("build/bootstrap"))
        java.nio.file.Files.writeString(java.nio.file.Path.of("build/bootstrap/overhead.txt"),"explicit statements: start=$startup first_poll=$firstPoll partial_commit=$partialCommit next_poll=$nextPoll completion_commit=$completionCommit peak_connections=${peak.get()} idle_connections=${open.get()}\n")
    }

    @Test
    fun `lost bootstrap start response leaves recoverable intent without assuming any application work`() {
        publish("a","A")
        val once=AtomicBoolean(true)
        val ds=faultSource { target,method,args ->
            val result=invoke(target,method,args)
            if(method.name=="commit" && once.compareAndSet(true,false))throw SQLException("lost start response","08006")
            result
        }
        assertEquals("08006",assertThrows(SQLException::class.java) { Consumer.bootstrap(ds,topic,group) }.sqlState)
        assertEquals(listOf("0:0","1:0"),positions())
        assertEquals(listOf("false","false"),database.query("SELECT bootstrap_complete::text FROM jpgmq.group_assignments ORDER BY partition_id"))
        assertEquals(listOf("0"),database.query("SELECT count(*) FROM jpgmq.group_members"))
        assertEquals(1,finish(resume()).size)
    }

    @Test
    fun `compaction cap lookup uses the pending bootstrap index among ordinary groups`() {
        repeat(4) { publish("k$it","V") }
        val consumer=start()
        database.execute("""
            INSERT INTO jpgmq.consumer_groups(name,topic_id,initial_offset,lease_millis)
            SELECT 'ordinary_'||i,${topic.id},'LATEST',86400000 FROM generate_series(1,1000)i;
            INSERT INTO jpgmq.group_assignments(group_id,topic_id,partition_id)
            SELECT g.id,g.topic_id,p.partition_id FROM jpgmq.consumer_groups g
            JOIN jpgmq.partition_offsets p ON p.topic_id=g.topic_id WHERE g.name LIKE 'ordinary_%';
            ANALYZE jpgmq.group_assignments
        """.trimIndent())
        val plan=source.connection.use { connection -> connection.createStatement().use { statement ->
            statement.executeQuery("""
                EXPLAIN (ANALYZE,BUFFERS) SELECT min(bootstrap_target) FROM jpgmq.group_assignments
                WHERE topic_id=${topic.id} AND partition_id=0 AND bootstrap_target IS NOT NULL AND NOT bootstrap_complete
                  AND bootstrap_valid_until IS NOT NULL
            """.trimIndent()).use { rows -> buildList { while(rows.next())add(rows.getString(1)) }.joinToString("\n") }
        } }
        assertTrue(plan.contains("group_assignments_bootstrap"),plan)
        java.nio.file.Files.createDirectories(java.nio.file.Path.of("build/bootstrap"))
        java.nio.file.Files.writeString(java.nio.file.Path.of("build/bootstrap/cap-plan.txt"),plan+"\n")
        finish(consumer)
    }

    @Test
    fun `parent cancellation leaves unacknowledged bootstrap intent for explicit recovery`() {
        publish("a","A")
        val parent=SupervisorJob()
        val consumer=Consumer.bootstrap(source,topic,group,CoroutineScope(Dispatchers.Default+parent)).also(consumers::add)
        val pending=consumer.poll(wait=Duration.ZERO)
        parent.cancel();consumer.close()
        assertEquals(listOf("0:0","1:0"),positions())
        assertEquals(listOf("false","false"),database.query("SELECT bootstrap_complete::text FROM jpgmq.group_assignments ORDER BY partition_id"))
        assertThrows(IllegalStateException::class.java) { Consumer(source,topic,group) }
        val recovered=resume()
        assertThrows(IllegalArgumentException::class.java) { recovered.commit(pending) }
        assertEquals(listOf(0L),finish(recovered).map { it.offset })
    }

    @Test
    fun `V9 upgrade preserves existing ownership and durable progress without inventing bootstrap completion`() {
        TestDatabase().use { old ->
            val ds=old.dataSource()
            Flyway.configure().dataSource(ds).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("8").load().migrate()
            val t=transaction(ds) { Jpgmq.createTopic(it,TopicConfig("legacy",1,true)) }
            Publisher(ds,t).publish(listOf(PublishRecord(byteArrayOf(1),byteArrayOf(1)),PublishRecord(byteArrayOf(2),byteArrayOf(2))))
            val pair=transaction(ds) { connection ->
                val g=ConsumerGroups.create(connection,t,GroupConfig("legacy"))
                g to ConsumerGroups.join(connection,g)
            }
            old.execute("UPDATE jpgmq.group_assignments SET next_offset=1")
            val before=old.query("SELECT member_id||':'||generation||':'||next_offset FROM jpgmq.group_assignments")
            Jpgmq.initialize(ds)
            assertEquals(before,old.query("SELECT member_id||':'||generation||':'||next_offset FROM jpgmq.group_assignments"))
            assertEquals(listOf("true:false"),old.query("SELECT (bootstrap_target IS NULL)::text||':'||bootstrap_complete::text FROM jpgmq.group_assignments"))
            transaction(ds) { ConsumerGroups.leave(it,pair.second) }
            Consumer.bootstrap(ds,t,GroupConfig("legacy")).use { c ->
                val batch=c.poll(wait=Duration.ZERO);assertEquals(listOf(0L,1L),batch.records.map { it.offset });c.commit(batch)
                assertTrue(c.bootstrapProgress().values.all { it.complete })
            }
        }
    }

    private fun start(ds: DataSource=source) = Consumer.bootstrap(ds,topic,group).also(consumers::add)
    private fun resume() = Consumer.resumeBootstrap(source,topic,group).also(consumers::add)
    private fun Consumer.closeFailure() { assertThrows(ConsumerFailedException::class.java) { close() } }
    private fun finish(consumer: Consumer,maxRecords: Int=256,apply: (List<ConsumerRecord>)->Unit = {}): List<ConsumerRecord> {
        val records=mutableListOf<ConsumerRecord>();var attempts=0
        while(consumer.bootstrapProgress().values.any { !it.complete }) {
            val batch=consumer.poll(maxRecords=maxRecords,wait=Duration.ZERO)
            records.addAll(batch.records);apply(batch.records);consumer.commit(batch)
            check(++attempts<100)
        }
        return records
    }
    private fun apply(state: MutableMap<String,String>,records: List<ConsumerRecord>) {
        records.forEach { val key=String(it.key!!);if(it.value==null)state.remove(key) else state[key]=String(it.value) }
    }
    private fun positions() = database.query("SELECT partition_id||':'||next_offset FROM jpgmq.group_assignments WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='view') ORDER BY partition_id")
    private fun publish(key: String,value: String?,partition: Int=0) = Publisher(source,topic).publish(PublishRecord(value?.toByteArray(),key.toByteArray(),partition=partition))
    private fun rotate(window: Long) { transaction { StorageWindows.provision(it,topic,window) };transaction { StorageWindows.activate(it,topic,window) };database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE state='sealed'") }
    private fun drain() { var n=0;while(Compaction.compact(source,topic)!=null)check(++n<100) }
    private fun reclaim() { var n=0;while(Retention.reclaim(source,topic))check(++n<100) }
    private fun <T> transaction(ds: DataSource=source,action: (Connection)->T): T = ds.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } } catch(error: Throwable) { try { connection.rollback() } catch(rollback: Throwable) { error.addSuppressed(rollback) };throw error }
    }
    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { createStatement().use { it.execute("SET application_name='$name'") } }
    }
    private fun pid(connection: Connection): Int = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next();rows.getInt(1) } }
    private fun awaitBlocked(name: String,blocker: Int) {
        val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
        while(System.nanoTime()<deadline) {
            if(database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single()!="0")return
            Thread.yield()
        }
        fail<Unit>("Expected blocked $name")
    }
    private fun faultSource(action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = proxy(source.connection,action)
    }
    private fun proxy(connection: Connection,action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): Connection =
        Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args -> action(connection,method,args) } as Connection
    private fun invoke(connection: Connection,method: java.lang.reflect.Method,args: Array<out Any?>?): Any? =
        try { method.invoke(connection,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
}
