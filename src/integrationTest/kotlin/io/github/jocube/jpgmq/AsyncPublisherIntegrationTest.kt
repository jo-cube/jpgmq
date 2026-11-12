package io.github.jocube.jpgmq

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.cancel
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class AsyncPublisherIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val producers = mutableListOf<AsyncPublisher>()
    private val buffered = AsyncPublisherConfig(maxBatchRecords=8, maxBatchBytes=1024, linger=Duration.ofSeconds(30), maxBufferedRecords=16, maxBufferedBytes=4096)

    @BeforeEach fun initialize() {
        database=TestDatabase(); source=database.dataSource(); Jpgmq.initialize(source)
        topic=transaction { Jpgmq.createTopic(it,TopicConfig("events",3)) }
    }
    @AfterEach fun cleanup() {
        try { producers.forEach { try { it.close() } catch(_: PublicationException) { } } }
        finally { database.close() }
    }

    @Test fun `record count flushes one atomic multipartition batch without a coroutine per record`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(maxBatchRecords=3))
        val results=(0..2).map { producer.submit(record(it,it)) }
        val published=withTimeout(5000) { results.map { it.await() } }
        assertEquals(listOf(0,1,2),published.map { it.partition }); assertTrue(published.all { it.offset==0L })
        assertEquals(listOf("3"),database.query("SELECT count(*) FROM jpgmq.topic_${topic.id} GROUP BY xmin"))
        producer.shutdown(); assertTrue(producer.isClosed)
    }

    @Test fun `the oldest accepted record triggers elapsed flushing without more submissions`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(linger=Duration.ofMillis(20)))
        val first=producer.submit(record(1))
        assertEquals(0L,withTimeout(5000) { first.await() }.offset)
        assertEquals("1",count())
        producer.shutdown()
    }

    @Test fun `byte budget forms exact prefixes and an oversized first record publishes alone`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(maxBatchBytes=24,maxBufferedBytes=128))
        val a=producer.submit(PublishRecord(ByteArray(6),byteArrayOf(1),partition=0)) // 12 binary bytes.
        val b=producer.submit(PublishRecord(ByteArray(6),byteArrayOf(2),partition=0))
        withTimeout(5000) { a.await(); b.await() }
        val big=producer.submit(PublishRecord(ByteArray(30),byteArrayOf(3),partition=0))
        withTimeout(5000) { big.await() }
        assertEquals(setOf("2:24","1:36"),database.query("""
            SELECT count(*)||':'||sum(octet_length(key)+coalesce(octet_length(value),0)+octet_length(headers))
            FROM jpgmq.topic_${topic.id} GROUP BY xmin
        """.trimIndent()).toSet())
        producer.shutdown()
    }

    @Test fun `UTF8 header frames keys values and tombstones round trip under the byte budget`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(maxBatchBytes=24,maxBufferedBytes=128))
        val headers=listOf(Header("💾",byteArrayOf(0,-1,2)))
        val result=producer.submit(PublishRecord(byteArrayOf(1,2,3),byteArrayOf(4),headers,partition=1)) // 24 bytes.
        withTimeout(5000) { result.await() }
        val tombstone=producer.submit(PublishRecord(null,byteArrayOf(4),headers,partition=1))
        producer.flush(); tombstone.await()
        val stored=PartitionReader(source,topic).use { it.read(1,0).records }
        assertArrayEquals(byteArrayOf(1,2,3),stored.first().value); assertNull(stored.last().value)
        assertEquals(headers,stored.first().headers); assertEquals(headers,stored.last().headers)
    }

    @Test fun `explicit flush and graceful close drain accepted records and reject subsequent submissions`() = runBlocking<Unit> {
        val producer=start()
        val receipts=List(5) { producer.submit(record(it)) }
        assertTrue(receipts.none { it.isCompleted })
        producer.flush(); assertTrue(receipts.all { it.isCompleted })
        val tail=producer.submit(record(99))
        producer.close()
        assertEquals(5L,tail.await().offset)
        assertThrows(IllegalStateException::class.java) { runBlocking { producer.submit(record(100)) } }
        producer.shutdown(); producer.flush(); assertEquals("6",count())
    }

    @ParameterizedTest @ValueSource(booleans=[false,true])
    fun `backpressure includes in flight records and cancelled admission never reaches the queue`(bytes: Boolean) = runBlocking<Unit> {
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val held=faultSource { connection,method,args ->
            if(method.name=="commit" && once.compareAndSet(true,false)) { entered.countDown(); release.await() }
            invoke(connection,method,args)
        }
        val config=buffered.copy(maxBatchRecords=1,maxBatchBytes=16,maxBufferedRecords=if(bytes)8 else 2,maxBufferedBytes=if(bytes)32 else 4096)
        val producer=start(held,config)
        try {
            val first=producer.submit(PublishRecord(ByteArray(10),byteArrayOf(1),partition=0))
            assertTrue(entered.await(5,TimeUnit.SECONDS))
            val second=producer.submit(PublishRecord(ByteArray(10),byteArrayOf(2),partition=0))
            val waiting=async(start=CoroutineStart.UNDISPATCHED) { producer.submit(PublishRecord(ByteArray(10),byteArrayOf(3),partition=0)) }
            assertFalse(waiting.isCompleted); waiting.cancelAndJoin()
            release.countDown(); producer.shutdown()
            assertEquals(listOf(0L,1L),listOf(first.await().offset,second.await().offset)); assertEquals("2",count())
        } finally { release.countDown() }
    }

    @Test fun `waiting submitters resume when capacity is released without exceeding one producer connection`() = runBlocking<Unit> {
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val held=faultSource { connection,method,args ->
            if(method.name=="commit" && once.compareAndSet(true,false)) { entered.countDown(); release.await() }
            invoke(connection,method,args)
        }
        val producer=start(held,buffered.copy(maxBatchRecords=1,maxBufferedRecords=1))
        try {
            val first=producer.submit(record(1)); assertTrue(entered.await(5,TimeUnit.SECONDS))
            val waiting=async(start=CoroutineStart.UNDISPATCHED) { producer.submit(record(2)) }
            assertFalse(waiting.isCompleted)
            release.countDown()
            val second=withTimeout(5000) { waiting.await() }
            producer.shutdown(); assertEquals(listOf(0L,1L),listOf(first.await().offset,second.await().offset))
        } finally { release.countDown() }
    }

    @Test fun `sequential submissions preserve per partition order deterministic keys and null key distribution`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(maxBatchRecords=5,maxBufferedRecords=32))
        val keyed=List(12) { producer.submit(PublishRecord(byteArrayOf(it.toByte()),"same".toByteArray())) }
        val unkeyed=List(9) { producer.submit(PublishRecord(byteArrayOf(it.toByte()))) }
        producer.shutdown()
        val results=keyed.map { it.await() }
        assertEquals(List(12) { it.toLong() },results.map { it.offset })
        assertEquals(setOf(Integer.remainderUnsigned(murmur3("same".toByteArray()),3)),results.map { it.partition }.toSet())
        assertEquals(listOf(3,3,3),unkeyed.map { it.await() }.groupingBy { it.partition }.eachCount().toSortedMap().values.toList())
    }

    @Test fun `concurrent submitters share bounded batches and retain their sequential order`() = runBlocking<Unit> {
        val open=AtomicInteger(); val peak=AtomicInteger()
        val tracked=object : DataSource by source {
            override fun getConnection(): Connection {
                val raw=source.connection; peak.accumulateAndGet(open.incrementAndGet(),::maxOf); val once=AtomicBoolean()
                return proxy(raw) { connection,method,args ->
                    try { invoke(connection,method,args) } finally { if(method.name=="close" && once.compareAndSet(false,true))open.decrementAndGet() }
                }
            }
        }
        val producer=start(tracked,buffered.copy(maxBatchRecords=16,maxBufferedRecords=64,linger=Duration.ofMillis(10)))
        val perWriter=List(4) { writer -> async(Dispatchers.Default) { List(20) { producer.submit(record(writer*20+it)) } } }.awaitAll()
        producer.shutdown()
        perWriter.forEach { receipts -> val offsets=receipts.map { it.await().offset }; assertTrue(offsets.zipWithNext().all { it.first<it.second }) }
        assertEquals("80",count()); assertEquals("80",database.query("SELECT count(DISTINCT key) FROM jpgmq.topic_${topic.id}").single())
        assertEquals(1,peak.get()); assertEquals(0,open.get())
    }

    @Test fun `database rejection rolls back the whole failed batch and fails queued records as unattempted`() = runBlocking<Unit> {
        database.execute("ALTER TABLE jpgmq.topic_${topic.id} ADD CHECK(value<>decode('ff','hex'))")
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val held=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="prepareStatement" && (args!![0] as String).startsWith("INSERT INTO jpgmq.topic_") && once.compareAndSet(true,false)) {
                return@faultSource Proxy.newProxyInstance(java.sql.PreparedStatement::class.java.classLoader,arrayOf(java.sql.PreparedStatement::class.java)) { _,m,a ->
                    if(m.name=="executeUpdate") { entered.countDown(); release.await() }
                    invoke(result!!,m,a)
                }
            }
            result
        }
        val producer=start(held,buffered.copy(maxBatchRecords=3))
        try {
            val batch=listOf(producer.submit(record(1,0)),producer.submit(PublishRecord(byteArrayOf(-1),partition=1)),producer.submit(record(2,2)))
            assertTrue(entered.await(5,TimeUnit.SECONDS))
            val queued=producer.submit(record(3))
            release.countDown()
            val errors=batch.map { failure(it) }
            assertTrue(errors.all { it.outcome==PublicationOutcome.NOT_COMMITTED })
            assertSame(errors[0].cause,errors[1].cause)
            val unattempted=failure(queued)
            assertEquals(PublicationOutcome.NOT_COMMITTED,unattempted.outcome)
            assertNull(unattempted.sqlState)
            assertEquals("0",count()); assertEquals(listOf("0","0","0"),heads())
            assertThrows(PublicationException::class.java) { runBlocking { producer.flush() } }
            val rejected=assertThrows(IllegalStateException::class.java) { runBlocking { producer.submit(record(4)) } }
            assertSame(producer.failure,rejected.cause)
        } finally { release.countDown() }
    }

    @ParameterizedTest @ValueSource(booleans=[false,true])
    fun `ambiguous commit stops later publication and is never retried`(committed: Boolean) = runBlocking<Unit> {
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true); val borrows=AtomicInteger()
        val broken=faultSource(onBorrow={ borrows.incrementAndGet() }) { connection,method,args ->
            if(method.name=="commit" && once.compareAndSet(true,false)) {
                entered.countDown(); release.await()
                if(committed)connection.commit()
                throw SQLException("lost commit reply","08006")
            }
            invoke(connection,method,args)
        }
        val producer=start(broken,buffered.copy(maxBatchRecords=2))
        try {
            val a=producer.submit(record(1)); val b=producer.submit(record(2))
            assertTrue(entered.await(5,TimeUnit.SECONDS)); val queued=producer.submit(record(3))
            release.countDown()
            assertEquals(PublicationOutcome.UNKNOWN,failure(a).outcome); assertEquals(PublicationOutcome.UNKNOWN,failure(b).outcome)
            val unattempted=failure(queued)
            assertEquals(PublicationOutcome.NOT_COMMITTED,unattempted.outcome); assertNull(unattempted.sqlState)
            assertEquals(if(committed)"2" else "0",count()); assertEquals(1,borrows.get())
            val recovered=start(config=buffered.copy(maxBatchRecords=1))
            assertEquals(if(committed)2L else 0L,withTimeout(5000) { recovered.submit(record(4)).await() }.offset)
        } finally { release.countDown() }
    }

    @Test fun `acknowledged commit with cleanup failure reports each committed record to its own receipt`() = runBlocking<Unit> {
        val once=AtomicBoolean(true)
        val broken=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="close" && once.compareAndSet(true,false))throw SQLException("cleanup failed","08006")
            result
        }
        val producer=start(broken,buffered.copy(maxBatchRecords=2))
        val a=producer.submit(record(1,0)); val b=producer.submit(record(2,1))
        assertEquals(PublishedRecord(topic.id,0,0),failure(a).records.single())
        val error=failure(b); assertEquals(PublicationOutcome.COMMITTED,error.outcome); assertEquals(PublishedRecord(topic.id,1,0),error.records.single())
        assertEquals("2",count())
    }

    @Test fun `connection acquisition failure is known uncommitted including a non SQL pool failure`() = runBlocking<Unit> {
        val unavailable=object : DataSource by source { override fun getConnection(): Connection = throw IllegalStateException("pool unavailable") }
        val producer=start(unavailable,buffered.copy(maxBatchRecords=1))
        assertEquals(PublicationOutcome.NOT_COMMITTED,failure(producer.submit(record(1))).outcome)
        assertEquals("0",count())
    }

    @Test fun `a close failure before releasing the JDBC resource is aborted without hiding its committed result`() = runBlocking<Unit> {
        val once=AtomicBoolean(true)
        val broken=faultSource { connection,method,args ->
            if(method.name=="close" && once.compareAndSet(true,false))throw SQLException("close failed before cleanup","08006")
            invoke(connection,method,args)
        }
        val producer=start(broken,buffered.copy(maxBatchRecords=1))
        val error=failure(producer.submit(record(1)))
        assertEquals(PublicationOutcome.COMMITTED,error.outcome)
        assertEquals(PublishedRecord(topic.id,0,0),error.records.single())
        try { producer.shutdown() } catch(_: PublicationException) { }
        source.assertReleased()
    }

    @Test fun `cancelling a receipt wait does not cancel publication or release borrowed buffers early`() = runBlocking<Unit> {
        val producer=start()
        val receipt=producer.submit(record(1))
        val waiting=launch(start=CoroutineStart.UNDISPATCHED) { receipt.await() }
        waiting.cancelAndJoin(); assertFalse(receipt.isCompleted)
        producer.flush(); assertEquals(0L,receipt.await().offset); assertEquals("1",count())
    }

    @Test fun `abort during buffering resolves every accepted receipt as not committed`() = runBlocking<Unit> {
        val producer=start()
        val receipts=List(4) { producer.submit(record(it)) }
        producer.abort(); assertTrue(producer.isClosed)
        assertTrue(receipts.all { it.isCompleted })
        receipts.forEach { assertEquals(PublicationOutcome.NOT_COMMITTED,failure(it).outcome) }
        assertEquals("0",count())
    }

    @Test fun `scope cancellation cancels blocked JDBC and leaves no jobs connections or pending receipts`() = runBlocking<Unit> {
        val parent=SupervisorJob()
        val producer=AsyncPublisher(source,topic,buffered.copy(maxBatchRecords=1),CoroutineScope(Dispatchers.Default+parent)).also(producers::add)
        source.connection.use { lock ->
            lock.autoCommit=false
            lock.createStatement().use { it.executeQuery("SELECT id FROM jpgmq.topics WHERE id=${topic.id} FOR NO KEY UPDATE").use { rows -> assertTrue(rows.next()) } }
            val receipt=producer.submit(record(1))
            awaitQuery("SELECT active_window FROM jpgmq.topics")
            parent.cancel(); withTimeout(5000) { producer.abort() }
            assertEquals(PublicationOutcome.NOT_COMMITTED,failure(receipt).outcome)
            assertFalse(parent.children.any()); lock.rollback()
        }
        assertEquals("0",count()); source.assertReleased()
    }

    @Test fun `force shutdown during commit retains ambiguity instead of substituting coroutine cancellation`() = runBlocking<Unit> {
        val entered=CountDownLatch(1); val release=CountDownLatch(1)
        val held=faultSource { connection,method,args ->
            if(method.name=="commit") { entered.countDown(); release.await() }
            invoke(connection,method,args)
        }
        val producer=start(held,buffered.copy(maxBatchRecords=1))
        try {
            val receipt=producer.submit(record(1)); assertTrue(entered.await(5,TimeUnit.SECONDS))
            val stop=async(start=CoroutineStart.UNDISPATCHED) { producer.abort() }
            // The real backend is terminated before the paused commit resumes.
            awaitNoBackend()
            release.countDown(); withTimeout(5000) { stop.await() }
            assertEquals(PublicationOutcome.UNKNOWN,failure(receipt).outcome)
        } finally { release.countDown() }
        assertEquals("0",count())
    }

    @Test fun `backend loss during a query is not committed and a new producer can recover`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(maxBatchRecords=1))
        source.connection.use { lock ->
            lock.autoCommit=false
            lock.createStatement().use { it.executeQuery("SELECT id FROM jpgmq.topics WHERE id=${topic.id} FOR NO KEY UPDATE").use { rows -> assertTrue(rows.next()) } }
            val receipt=producer.submit(record(1)); awaitQuery("SELECT active_window FROM jpgmq.topics")
            database.execute("SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND query LIKE 'SELECT active_window FROM jpgmq.topics%' AND state='active'")
            assertEquals(PublicationOutcome.NOT_COMMITTED,failure(receipt).outcome); lock.rollback()
        }
        val next=start(config=buffered.copy(maxBatchRecords=1))
        assertEquals(0L,withTimeout(5000) { next.submit(record(2)).await() }.offset)
    }

    @Test fun `a committed result survives forced cancellation and an earlier flush excludes later queued failure`() = runBlocking<Unit> {
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val committed=faultSource { connection,method,args ->
            val result=invoke(connection,method,args)
            if(method.name=="commit" && once.compareAndSet(true,false)) { entered.countDown(); release.await() }
            result
        }
        val producer=start(committed,buffered.copy(maxBatchRecords=1))
        try {
            val first=producer.submit(record(1)); assertTrue(entered.await(5,TimeUnit.SECONDS))
            assertEquals("1",count())
            val flush=async(start=CoroutineStart.UNDISPATCHED) { producer.flush() }
            val queued=producer.submit(record(2))
            val stopping=async(start=CoroutineStart.UNDISPATCHED) { producer.abort() }
            release.countDown(); withTimeout(5000) { stopping.await(); flush.await() }
            assertEquals(0L,first.await().offset)
            assertEquals(PublicationOutcome.NOT_COMMITTED,failure(queued).outcome)
            assertEquals("1",count())
        } finally { release.countDown() }
    }

    @Test fun `cancelling a graceful shutdown wait does not withdraw accepted records`() = runBlocking<Unit> {
        val entered=CountDownLatch(1); val release=CountDownLatch(1); val once=AtomicBoolean(true)
        val held=faultSource { connection,method,args ->
            if(method.name=="commit" && once.compareAndSet(true,false)) { entered.countDown(); release.await() }
            invoke(connection,method,args)
        }
        val producer=start(held,buffered.copy(maxBatchRecords=1))
        try {
            val first=producer.submit(record(1)); assertTrue(entered.await(5,TimeUnit.SECONDS))
            val second=producer.submit(record(2))
            val waiting=launch(start=CoroutineStart.UNDISPATCHED) { producer.shutdown() }
            waiting.cancelAndJoin()
            assertThrows(IllegalStateException::class.java) { runBlocking { producer.submit(record(3)) } }
            release.countDown(); withTimeout(5000) { producer.shutdown() }
            assertEquals(listOf(0L,1L),listOf(first.await().offset,second.await().offset))
        } finally { release.countDown() }
    }

    @Test fun `invalid input never consumes admission capacity or poisons accepted work`() = runBlocking<Unit> {
        val producer=start()
        assertThrows(IllegalArgumentException::class.java) { runBlocking { producer.submit(record(1,3)) } }
        assertThrows(IllegalArgumentException::class.java) { runBlocking { producer.submit(PublishRecord(ByteArray(5000))) } }
        assertThrows(IllegalArgumentException::class.java) { runBlocking { producer.submit(PublishRecord(null,headers=listOf(Header("\uD800",byteArrayOf(1))))) } }
        val valid=producer.submit(record(2)); producer.flush(); assertEquals(0L,valid.await().offset)
        val compacted=transaction { Jpgmq.createTopic(it,TopicConfig("compacted",1,true)) }
        val compact=AsyncPublisher(source,compacted,buffered).also(producers::add)
        assertThrows(IllegalArgumentException::class.java) { runBlocking { compact.submit(PublishRecord(null)) } }
        compact.shutdown()
        assertThrows(IllegalArgumentException::class.java) { AsyncPublisherConfig(maxBatchRecords=0) }
        assertThrows(IllegalArgumentException::class.java) { AsyncPublisherConfig(maxBufferedBytes=1) }
        assertThrows(IllegalArgumentException::class.java) { AsyncPublisherConfig(linger=Duration.ofMillis(-1)) }
    }

    @Test fun `concurrent flushes settle the accepted prefix without enqueueing unbounded control messages`() = runBlocking<Unit> {
        val producer=start(config=buffered.copy(maxBatchRecords=100,maxBufferedRecords=100,maxBufferedBytes=10000))
        val receipts=List(50) { producer.submit(record(it)) }
        List(20) { async { producer.flush() } }.awaitAll()
        assertTrue(receipts.all { it.isCompleted }); assertEquals("50",count())
        producer.shutdown()
    }

    private fun start(ds: DataSource=source, config: AsyncPublisherConfig=buffered) = AsyncPublisher(ds,topic,config).also(producers::add)
    private fun record(value: Int, partition: Int=0) = PublishRecord(byteArrayOf(value.toByte()),byteArrayOf(value.toByte()),partition=partition)
    private suspend fun failure(pending: PendingPublication): PublicationException {
        try { withTimeout(5000) { pending.await() }; fail<Unit>("Expected publication failure") }
        catch(error: PublicationException) { return error }
        error("Unreachable")
    }
    private fun count() = database.query("SELECT count(*) FROM jpgmq.topic_${topic.id}").single()
    private fun heads() = database.query("SELECT next_offset::text FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} ORDER BY partition_id")
    private fun awaitQuery(prefix: String) = await { database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND query LIKE '$prefix%' AND state='active'").single()!="0" }
    private fun awaitNoBackend() = await { database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND state='idle in transaction'").single()=="0" }
    private fun await(condition: ()->Boolean) {
        val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
        while(System.nanoTime()<deadline) { if(condition())return; Thread.yield() }
        fail<Unit>("Database did not reach the expected coordination point")
    }
    private fun <T> transaction(action: (Connection)->T): T = source.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } } catch(error: Throwable) { connection.rollback(); throw error }
    }
    private fun faultSource(onBorrow: ()->Unit = {}, action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): DataSource = object : DataSource by source {
        override fun getConnection(): Connection { onBorrow(); return proxy(source.connection,action) }
    }
    private fun proxy(connection: Connection, action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): Connection =
        Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args -> action(connection,method,args) } as Connection
    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? =
        try { method.invoke(target,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
}
