package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class WindowMetadataIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    @BeforeEach fun initialize() { database=TestDatabase();source=database.dataSource();Jpgmq.initialize(source) }
    @AfterEach fun cleanup() { if(::database.isInitialized)database.close() }

    @Test fun `obsolete plain metadata is pruned without changing progress floors or idle rotation detection`() {
        val topic=topic("plain")
        repeat(6) { publish(topic,it);rotate(topic,it+1L) }
        Consumer(source,topic,GroupConfig("reader",InitialOffset.EARLIEST)).use { consumer ->
            val batch=consumer.poll(wait=Duration.ZERO);assertEquals(6,batch.records.size);consumer.commit(batch)
        }
        reclaim(topic)
        val progress=database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id")
        val floors=database.query("SELECT next_offset||':'||deletion_offset FROM jpgmq.replay_floors ORDER BY partition_id")
        repeat(5) { assertEquals(3,transaction { WindowMetadata.prune(it,topic) }) }
        assertEquals(0,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(listOf("5:reclaimed","6:active"),windows(topic))
        assertEquals(listOf("2"),database.query("SELECT count(*) FROM jpgmq.window_partition_ends"))
        assertEquals(progress,database.query("SELECT next_offset FROM jpgmq.group_assignments ORDER BY partition_id"))
        assertEquals(floors,database.query("SELECT next_offset||':'||deletion_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
        database.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '2 hours' WHERE state='active'")
        val plan=source.connection.use { maintenancePlan(it,topic,0) }
        assertNull(plan.window);assertFalse(plan.prune)
        assertFalse(transaction { StorageWindows.activate(it,topic,1) })
        assertFalse(transaction { StorageWindows.provision(it,topic,1) })
        assertEquals(6L,publish(topic,6).offset)
        source.assertReleased()
    }

    @Test fun `the latest published identity is retained but older retries need no reclaimed source metadata`() {
        val topic=topic("keyed",true)
        publish(topic,0)
        Publisher(source,topic).publish(PublishRecord(null,byteArrayOf(9),partition=1));rotate(topic,1)
        val first=Compaction.compact(source,topic)!!
        assertNotNull(Compaction.compact(source,topic))
        reclaim(topic);rotate(topic,2);reclaim(topic)
        assertEquals(0,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(listOf("0:reclaimed","1:reclaimed","2:active"),windows(topic))
        assertFalse(transaction { Compaction.publish(it,topic,first) })
        Publisher(source,topic).publish(PublishRecord(byteArrayOf(9),byteArrayOf(9),partition=0))
        rotate(topic,3)
        val latest=Compaction.compact(source,topic)!!
        reclaim(topic)
        assertEquals(3,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(3,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(listOf("2:reclaimed","3:active"),windows(topic))
        assertFalse(transaction { Compaction.publish(it,topic,first) })
        assertFalse(transaction { Compaction.publish(it,topic,latest) })
        assertEquals(listOf("0","0"),database.query("SELECT next_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
        val records=PartitionReader(source,topic).use { it.read(0,0).records+it.read(1,0).records }
        assertEquals(listOf(0L,1L,0L),records.map { it.offset });assertNull(records.last().value)
        Consumer.bootstrap(source,topic,GroupConfig("fresh",InitialOffset.EARLIEST)).use { consumer ->
            val all=mutableListOf<ConsumerRecord>()
            do {
                val batch=consumer.poll(wait=Duration.ZERO);all.addAll(batch.records);consumer.commit(batch)
                val status=consumer.bootstrapProgress()
            } while(status.size!=2 || status.values.any { !it.complete })
            assertEquals(records.map(::contents),all.map(::contents))
        }
    }

    @Test fun `boundary deletion is bounded and rollback or backend loss preserves an unfinished cleanup`() {
        val topic=topic("many",partitions=2001)
        publish(topic,0);rotate(topic,1);rotate(topic,2);reclaim(topic)
        database.execute("ANALYZE jpgmq.window_partition_ends")
        val plan=database.query("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) SELECT partition_id FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id} AND window_id=0 ORDER BY partition_id LIMIT 1000")
        val directory=java.nio.file.Path.of("build/maintenance-capacity");java.nio.file.Files.createDirectories(directory)
        java.nio.file.Files.writeString(directory.resolve("pruning-plan.txt"),plan.joinToString("\n")+"\n")
        source.connection.use { connection ->
            connection.autoCommit=false
            assertEquals(1000,WindowMetadata.prune(connection,topic));connection.rollback()
            assertEquals(listOf("2001"),database.query("SELECT count(*) FROM jpgmq.window_partition_ends WHERE window_id=0"))
            assertEquals(1000,WindowMetadata.prune(connection,topic))
            val pid=connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next();rows.getInt(1) } }
            database.execute("SELECT pg_terminate_backend($pid)")
            assertThrows(SQLException::class.java) { connection.commit() }
        }
        assertEquals(listOf("2001"),database.query("SELECT count(*) FROM jpgmq.window_partition_ends WHERE window_id=0"))
        assertEquals(1000,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(1000,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(2,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(listOf("1:reclaimed","2:active"),windows(topic))
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { WindowMetadata.prune(connection,topic) }
            connection.transactionIsolation=Connection.TRANSACTION_REPEATABLE_READ;connection.autoCommit=false
            assertThrows(IllegalArgumentException::class.java) { WindowMetadata.prune(connection,topic) };connection.rollback()
        }
    }

    @Test fun `concurrent pruners skip locked windows and a lost commit reply is safely retried`() {
        val topic=topic("parallel");repeat(4) { publish(topic,it);rotate(topic,it+1L) };reclaim(topic)
        val other=topic("other");repeat(2) { publish(other,it);rotate(other,it+1L) };reclaim(other)
        source.connection.use { earlier ->
            earlier.autoCommit=false;assertEquals(3,WindowMetadata.prune(earlier,topic))
            assertEquals(3,transaction { WindowMetadata.prune(it,topic) })
            assertEquals(4L,publish(topic,4).offset)
            earlier.rollback()
        }
        source.connection.use { connection ->
            connection.autoCommit=false
            assertEquals(3,WindowMetadata.prune(connection,topic))
            val lost=object : Connection by connection {
                override fun commit() { connection.commit();throw SQLException("lost prune commit response","08006") }
            }
            assertThrows(SQLException::class.java) { lost.commit() };connection.rollback()
        }
        assertEquals(3,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(0,transaction { WindowMetadata.prune(it,topic) })
        assertEquals(listOf("3:reclaimed","4:active"),windows(topic))
        assertEquals(listOf("0:reclaimed","1:reclaimed","2:active"),windows(other))
    }

    @Test fun `a superseded preparer cannot insert references after its old metadata has been pruned`() {
        val topic=topic("stale",true)
        publish(topic,0);rotate(topic,1)
        val paused=CountDownLatch(1);val release=CountDownLatch(1);val locks=AtomicInteger()
        val delayed=object : DataSource by source {
            override fun getConnection(): Connection {
                val raw=source.connection
                return Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args ->
                    if(method.name=="prepareStatement" && (args!![0] as String).contains("FROM jpgmq.compaction_state s JOIN") && locks.incrementAndGet()==2) {
                        paused.countDown();check(release.await(10,TimeUnit.SECONDS))
                    }
                    try { method.invoke(raw,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
                } as Connection
            }
        }
        Executors.newSingleThreadExecutor().use { workers ->
            val old=workers.submit<CompactionJob?> { Compaction.prepare(delayed,topic) }
            try {
                assertTrue(paused.await(10,TimeUnit.SECONDS))
                val first=Compaction.compact(source,topic)!!
                publish(topic,1);rotate(topic,2);assertNotNull(Compaction.compact(source,topic));reclaim(topic)
                assertEquals(3,transaction { WindowMetadata.prune(it,topic) })
                release.countDown();assertNull(old.get(10,TimeUnit.SECONDS))
                assertFalse(transaction { Compaction.publish(it,topic,first) })
                assertEquals(listOf("1:reclaimed","2:active"),windows(topic))
                assertEquals(listOf(0L,1L),PartitionReader(source,topic).use { it.read(0,0).records.map { r -> r.offset } })
            } finally { release.countDown() }
        }
    }

    @Test fun `a delayed reclaimer cannot mistake the next window for its pruned completed target`() {
        val topic=topic("delayed-ddl");repeat(4) { publish(topic,it);rotate(topic,it+1L) }
        val paused=CountDownLatch(1);val release=CountDownLatch(1);val once=AtomicBoolean(true)
        val delayed=object : DataSource by source {
            override fun getConnection(): Connection {
                val raw=source.connection
                return object : Connection by raw {
                    override fun commit() {
                        raw.commit()
                        if(once.compareAndSet(true,false)) { paused.countDown();check(release.await(10,TimeUnit.SECONDS)) }
                    }
                }
            }
        }
        Executors.newSingleThreadExecutor().use { workers ->
            val old=workers.submit<Boolean> { Retention.reclaim(delayed,topic) }
            try {
                assertTrue(paused.await(10,TimeUnit.SECONDS))
                assertEquals(0,transaction { WindowMetadata.prune(it,topic) })
                assertTrue(Retention.reclaim(source,topic))
                assertEquals(3,transaction { WindowMetadata.prune(it,topic) })
                release.countDown();assertFalse(old.get(10,TimeUnit.SECONDS))
                assertEquals(listOf("1:sealed","2:sealed","3:sealed","4:active"),windows(topic))
                assertEquals(listOf("true"),database.query("SELECT (to_regclass('jpgmq.topic_${topic.id}_w1') IS NOT NULL)::text"))
                assertEquals(4L,publish(topic,4).offset)
                assertTrue(Retention.reclaim(source,topic))
            } finally { release.countDown() }
        }
    }

    @Test fun `pruning uses the maintenance generation and an expired pinned transaction precedes takeover`() {
        val topic=topic("fenced");repeat(3) { publish(topic,it);rotate(topic,it+1L) };reclaim(topic)
        val claim=transaction { MaintenanceClaims.claim(it,topic.id,UUID.randomUUID()) }!!
        val old=MaintenanceConnections(source,AtomicBoolean()).source(claim)
        transaction(old) { connection ->
            assertEquals(3,WindowMetadata.prune(connection,topic))
            connection.createStatement().use { it.execute("UPDATE jpgmq.maintenance_topics SET lease_until=clock_timestamp()-interval '1 second' WHERE topic_id=${topic.id}") }
            assertNull(transaction { MaintenanceClaims.claim(it,topic.id,UUID.randomUUID()) })
        }
        val next=transaction { MaintenanceClaims.claim(it,topic.id,UUID.randomUUID()) }!!
        assertTrue(next.generation>claim.generation)
        assertThrows(MaintenanceOwnershipLost::class.java) { transaction(old) { WindowMetadata.prune(it,topic) } }
        val fresh=MaintenanceConnections(source,AtomicBoolean()).source(next)
        assertEquals(3,transaction(fresh) { WindowMetadata.prune(it,topic) })
        transaction { MaintenanceClaims.finish(it,next,0,null) }
        assertEquals(listOf("2:reclaimed","3:active"),windows(topic))
    }

    @Test fun `automatic maintenance prunes historical rows and remains idle with only required metadata`() {
        val topic=topic("automatic",true)
        repeat(6) { publish(topic,it);rotate(topic,it+1L);while(Compaction.compact(source,topic)!=null) { } }
        reclaim(topic)
        Jpgmq.start(source).use { worker ->
            val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
            while(windows(topic).size>2 && System.nanoTime()<deadline)Thread.yield()
            assertEquals(listOf("5:reclaimed","6:active"),windows(topic));assertNull(worker.lastFailure)
            assertFalse(source.connection.use { maintenancePlan(it,topic,0) }.needed)
        }
        source.assertReleased()
    }

    private fun topic(name: String,compacted: Boolean=false,partitions: Int=2)=transaction {
        Jpgmq.createTopic(it,TopicConfig(name,partitions,compacted, retention = if (compacted) null else Duration.ofMillis(1), compactionLag = if (compacted) Duration.ofMillis(1) else Duration.ZERO, tombstoneRetention = if (compacted) Duration.ofMillis(1) else null))
    }
    private fun publish(topic: Topic,key: Int)=Publisher(source,topic).publish(PublishRecord(byteArrayOf(key.toByte()),byteArrayOf(key.toByte()),partition=0))
    private fun rotate(topic: Topic,window: Long) {
        transaction { StorageWindows.provision(it,topic,window) };transaction { StorageWindows.activate(it,topic,window) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 hour' WHERE topic_id=${topic.id} AND state='sealed'")
    }
    private fun reclaim(topic: Topic) { var n=0;while(Retention.reclaim(source,topic))check(++n<20) }
    private fun windows(topic: Topic)=database.query("SELECT window_id||':'||state FROM jpgmq.storage_windows WHERE topic_id=${topic.id} ORDER BY window_id")
    private fun <T> transaction(ds: DataSource=source,action: (Connection)->T): T=ds.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } } catch(error: Throwable) { runCatching { connection.rollback() };throw error }
    }
    private fun contents(record: ConsumerRecord)=listOf(record.topicId,record.partition,record.offset,
        record.key?.toList(),record.value?.toList(),record.headers,record.appendedAt)

}
