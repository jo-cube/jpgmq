package jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

class CompactionIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("state", 2, true, Duration.ofHours(1))) }
    }

    @AfterEach
    fun cleanup() { if (::database.isInitialized) database.close() }

    @Test
    fun `bounded ranges retain the last exact key and original metadata`() {
        val publisher = Publisher(source, topic)
        val headers = listOf(Header("x\u0000", byteArrayOf(-1, 0)), Header("x\u0000", byteArrayOf()))
        publisher.publish(List(1205) { PublishRecord(byteArrayOf(it.toByte()), byteArrayOf(0, -1), headers, 0) })
        val expected = read(0).last()
        seal(1)
        val first = Compaction.compact(source, topic)!!
        assertEquals(1000, first.sourceRecords)
        assertEquals(1000L, first.targetOffset)
        assertEquals(1, first.keys)
        assertEquals(listOf(999L) + (1000L..1204L), offsets(0))
        val second = Compaction.compact(source, topic)!!
        assertEquals(205, second.sourceRecords)
        assertEquals(1205L, second.targetOffset)
        assertEquals(listOf(1204L), offsets(0))
        val actual = read(0).single()
        assertArrayEquals(expected.key, actual.key)
        assertArrayEquals(expected.value, actual.value)
        assertEquals(headers, actual.headers)
        assertEquals(expected.appendedAt, actual.appendedAt)
        assertEquals(listOf("0:1205", "1:0"), frontiers())
        assertEquals(listOf("1205"), database.query("SELECT count(*) FROM jpgmq.topic_${topic.id}"))
        assertEquals(listOf("0", "0"), database.query("SELECT next_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
        assertNull(Compaction.compact(source, topic))
        assertFalse(transaction { Compaction.publish(it, topic, first) })
        source.assertReleased()
    }

    @Test
    fun `keys partitions tombstones and resurrection span several windows`() {
        publish(0, "a", "old"); publish(0, "b", "B"); publish(1, "a", "other")
        seal(1); drain()
        publish(0, "a", null); publish(0, "b", "new"); publish(0, "a", null)
        seal(2); drain()
        assertEquals(listOf(3L, 4L), offsets(0))
        assertNull(read(0).last().value)
        assertEquals(listOf(0L), offsets(1))
        publish(0, "a", "resurrected")
        seal(3); drain()
        assertEquals(listOf(3L, 5L), offsets(0))
        assertEquals("resurrected", String(read(0).last().value!!))
        assertEquals(listOf("0:6", "1:1"), frontiers())
        assertEquals(listOf("sealed", "sealed", "sealed", "active"), database.query("SELECT state FROM jpgmq.storage_windows ORDER BY window_id"))
        assertEquals(listOf("0", "0"), database.query("SELECT next_offset FROM jpgmq.replay_floors ORDER BY partition_id"))
    }

    @Test
    fun `wide binary keys remain exact even when digest buckets collide`() {
        val wide = ByteArray(16384).also { java.util.Random(42).nextBytes(it) }
        Publisher(source, topic).publish(listOf(PublishRecord(byteArrayOf(1), wide, partition=0), PublishRecord(byteArrayOf(2), byteArrayOf(), partition=0)))
        seal(1); drain()
        // Force the indexed buckets to collide without changing the production query. The
        // generated digest is replaced only in this disposable test table, never in production.
        database.execute("""
            ALTER TABLE jpgmq.compacted_${topic.id} ALTER COLUMN key_hash DROP EXPRESSION;
            UPDATE jpgmq.compacted_${topic.id} SET key_hash=sha256(decode('','hex'));
            ALTER TABLE jpgmq.compacted_${topic.id} ALTER COLUMN key_hash SET DEFAULT sha256(decode('','hex'))
        """.trimIndent())
        Publisher(source, topic).publish(PublishRecord(null, byteArrayOf(), partition=0))
        seal(2); drain()
        val records = read(0)
        assertEquals(listOf(0L, 2L), records.map { it.offset })
        assertArrayEquals(wide, records.first().key)
        assertNull(records.last().value)
        Publisher(source, topic).publish(listOf(PublishRecord(byteArrayOf(3), wide, partition=1), PublishRecord(byteArrayOf(4), wide, partition=1)))
        seal(3); drain()
        assertEquals(1, read(1).size)
        assertArrayEquals(wide, read(1).single().key)
    }

    @Test
    fun `source byte budget bounds work and an oversized first record makes progress`() {
        Publisher(source, topic).publish(List(600) { PublishRecord(ByteArray(16384), byteArrayOf(1), partition=0) })
        seal(1)
        val first = Compaction.compact(source, topic)!!
        assertTrue(first.sourceBytes <= 8L*1024*1024)
        assertTrue(first.sourceRecords in 1 until 600)
        drain()
        Publisher(source, topic).publish(listOf(PublishRecord(ByteArray(9*1024*1024), byteArrayOf(2), partition=0), PublishRecord(byteArrayOf(3), byteArrayOf(3), partition=0)))
        seal(2)
        val oversized = Compaction.compact(source, topic)!!
        assertEquals(1, oversized.sourceRecords)
        assertTrue(oversized.sourceBytes > 8L*1024*1024)
        drain()
        PartitionReader(source, topic).use { reader ->
            val one = reader.read(0, 600, ReadLimits(10, 1))
            assertEquals(listOf(600L), one.records.map { it.offset })
            assertEquals(601L, one.nextOffset)
            assertEquals(601L, reader.read(0, one.nextOffset, ReadLimits(1, 1)).records.single().offset)
            assertTrue(reader.read(0, 600, ReadLimits(10, 1), false).records.isEmpty())
        }
    }

    @Test
    fun `empty sparse and maximum end cursors use offsets rather than counts`() {
        seal(1)
        assertNull(Compaction.compact(source, topic))
        publish(0, "a", "A"); publish(0, "a", "new"); publish(0, "b", "B"); publish(0, "b", null)
        // A legacy committed gap is legal input; no record is fabricated to fill it.
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=9223372036854775807 WHERE topic_id=${topic.id} AND partition_id=0")
        seal(2); drain()
        assertEquals(listOf(1L, 3L), offsets(0))
        assertEquals("9223372036854775807", frontiers().first().substringAfter(':'))
        PartitionReader(source, topic).use { reader ->
            assertEquals(2L, reader.read(0, 0, ReadLimits(1)).nextOffset)
            assertEquals(4L, reader.read(0, 2, ReadLimits(1)).nextOffset)
            assertEquals(4L, reader.read(0, 4).nextOffset)
            assertEquals(Long.MAX_VALUE, reader.read(0, Long.MAX_VALUE).nextOffset)
        }
    }

    @Test
    fun `unsealed young unlimited and noncompacted inputs are preserved`() {
        publish(0, "a", "A")
        assertNull(Compaction.compact(source, topic))
        transaction { StorageWindows.provision(it, topic, 1) }
        transaction { StorageWindows.activate(it, topic, 1) }
        assertNull(Compaction.compact(source, topic))
        val unlimited = transaction { Jpgmq.createTopic(it, TopicConfig("unlimited", 1, true)) }
        Publisher(source, unlimited).publish(PublishRecord(byteArrayOf(1), byteArrayOf(2)))
        transaction { StorageWindows.provision(it, unlimited, 1) }
        transaction { StorageWindows.activate(it, unlimited, 1) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '100 years' WHERE topic_id=${unlimited.id} AND state='sealed'")
        assertNull(Compaction.compact(source, unlimited))
        val plain = transaction { Jpgmq.createTopic(it, TopicConfig("plain", 1)) }
        Publisher(source, plain).publish(PublishRecord(byteArrayOf(3)))
        assertThrows(IllegalArgumentException::class.java) { Compaction.prepare(source, plain) }
        assertEquals(listOf("1"), database.query("SELECT count(*) FROM jpgmq.topic_${plain.id}"))
        assertEquals(listOf("false"), database.query("SELECT (to_regclass('jpgmq.compacted_${plain.id}') IS NOT NULL)::text"))
    }

    @Test
    fun `unpublished apply rollback and commit expose complete old or new snapshots`() {
        publish(0, "a", "A"); publish(0, "b", "B")
        seal(1); drain()
        publish(0, "a", null); publish(0, "b", "new")
        seal(2)
        val old = offsets(0)
        val job = Compaction.prepare(source, topic)!!
        assertEquals(old, offsets(0))
        source.connection.use { applying ->
            applying.autoCommit = false
            assertTrue(Compaction.publish(applying, topic, job))
            assertEquals(old, offsets(0))
            assertEquals(listOf("0:2", "1:0"), frontiers())
            applying.rollback()
            assertEquals(old, offsets(0))
        }
        transaction { assertTrue(Compaction.publish(it, topic, job)) }
        assertEquals(listOf(2L, 3L), offsets(0))
        assertEquals(listOf("0:4", "1:0"), frontiers())
        assertFalse(transaction { Compaction.publish(it, topic, job) })
    }

    @Test
    fun `one reader statement retains its old snapshot while publication commits`() {
        publish(0, "a", "A"); publish(0, "b", "B"); publish(0, "a", null)
        seal(1)
        val job = Compaction.prepare(source, topic)!!
        source.connection.use { reading ->
            reading.autoCommit = false
            reading.prepareStatement(readSql(topic.id, true)).use { statement ->
                statement.fetchSize = 1
                bindRead(statement)
                statement.executeQuery().use { rows ->
                    assertTrue(rows.next()); assertEquals(0L, rows.getLong(1))
                    transaction { Compaction.publish(it, topic, job) }
                    val remaining = buildList { while (rows.next()) add(rows.getLong(1)) }
                    assertEquals(listOf(1L, 2L), remaining)
                }
            }
            reading.commit()
        }
        assertEquals(listOf(1L, 2L), offsets(0))
    }

    @Test
    fun `failed base insert restores deleted values and leaves a ready retryable job`() {
        publish(0, "a", "old"); seal(1); drain()
        publish(0, "a", "new"); seal(2)
        val job = Compaction.prepare(source, topic)!!
        database.execute("""
            CREATE FUNCTION public.reject_base() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'} BEGIN RAISE EXCEPTION 'injected base failure'; END ${'$'}${'$'};
            CREATE TRIGGER reject_base BEFORE INSERT ON jpgmq.compacted_${topic.id} FOR EACH ROW EXECUTE FUNCTION public.reject_base()
        """.trimIndent())
        assertThrows(SQLException::class.java) { transaction { Compaction.publish(it, topic, job) } }
        assertEquals(listOf("old"), database.query("SELECT convert_from(value,'UTF8') FROM jpgmq.compacted_${topic.id}"))
        assertEquals(listOf("ready"), database.query("SELECT status FROM jpgmq.compaction_state"))
        database.execute("DROP TRIGGER reject_base ON jpgmq.compacted_${topic.id}")
        assertEquals(job, Compaction.compact(source, topic))
        assertEquals(listOf(1L), offsets(0))
    }

    @Test
    fun `preparation interruption is recoverable without publishing partial candidates`() {
        publish(0, "a", "A"); seal(1)
        val unavailable = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                if (method.name == "prepareStatement" && (args?.firstOrNull() as? String)?.startsWith("WITH prefix") == true) throw SQLException("input unavailable", "08006")
                invoke(target, method, args)
            }
        }
        assertThrows(SQLException::class.java) { Compaction.prepare(unavailable, topic) }
        assertEquals(listOf("building:1"), database.query("SELECT status||':'||job_id FROM jpgmq.compaction_state"))
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.compaction_candidates"))
        assertEquals(listOf(0L), offsets(0))
        assertEquals(1L, Compaction.compact(source, topic)!!.id)
    }

    @Test
    fun `backend loss before commit rolls back and a lost successful commit response is idempotent`() {
        publish(0, "a", "old"); publish(0, "a", "new"); seal(1)
        val job = Compaction.prepare(source, topic)!!
        source.connection.use { applying ->
            applying.autoCommit = false
            assertTrue(Compaction.publish(applying, topic, job))
            val pid = applying.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next(); rows.getInt(1) } }
            database.executeAsAdmin("SELECT pg_terminate_backend($pid)")
            assertThrows(SQLException::class.java) { applying.commit() }
        }
        assertEquals(listOf("0:0", "1:0"), frontiers())
        val lost = publicationFailure(afterCommit = true)
        assertEquals("08006", assertThrows(SQLException::class.java) { Compaction.compact(lost, topic) }.sqlState)
        assertEquals(listOf("published"), database.query("SELECT status FROM jpgmq.compaction_state"))
        assertEquals(listOf(1L), offsets(0))
        assertFalse(transaction { Compaction.publish(it, topic, job) })
    }

    @Test
    fun `cleanup failure after successful publication does not revert durable state`() {
        publish(0, "a", "old"); publish(0, "a", "new"); seal(1)
        assertThrows(SQLException::class.java) { Compaction.compact(publicationFailure(afterCommit = false), topic) }
        assertEquals(listOf("published"), database.query("SELECT status FROM jpgmq.compaction_state"))
        assertEquals(listOf(1L), offsets(0))
        assertNull(Compaction.compact(source, topic))
    }

    @Test
    fun `concurrent compactors serialize publication while append traffic and other topics progress`() {
        Publisher(source, topic).publish(List(2200) { PublishRecord(byteArrayOf(it.toByte()), byteArrayOf((it%20).toByte()), partition=it%2) })
        seal(1)
        val job = Compaction.prepare(source, topic)!!
        source.connection.use { first ->
            first.autoCommit = false
            Compaction.publish(first, topic, job)
            Executors.newSingleThreadExecutor().use { workers ->
                val named = named("blocked-compaction")
                val second = workers.submit<Boolean> { transaction(named) { Compaction.publish(it, topic, job) } }
                try {
                    awaitBlocked("blocked-compaction", pid(first))
                    assertFalse(second.isDone)
                    publish(1, "active", "append")
                    val other = transaction { Jpgmq.createTopic(it, TopicConfig("other", 1, true, Duration.ofHours(1))) }
                    Publisher(source, other).publish(PublishRecord(byteArrayOf(1), byteArrayOf(1)))
                    transaction { StorageWindows.provision(it,other,1) }
                    transaction { StorageWindows.activate(it,other,1) }
                    database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${other.id} AND state='sealed'")
                    assertNotNull(Compaction.compact(source,other))
                    first.commit()
                    assertFalse(second.get(10, TimeUnit.SECONDS))
                } finally { first.rollback() }
            }
        }
        Executors.newFixedThreadPool(4).use { workers ->
            val start = CyclicBarrier(4)
            val tasks = List(4) { workers.submit { start.await(10, TimeUnit.SECONDS); drain() } }
            tasks.forEach { it.get(30, TimeUnit.SECONDS) }
        }
        drain()
        assertEquals(listOf("0:1100", "1:1100"), frontiers().take(2))
        assertEquals(10, read(0).size)
        assertEquals(11, read(1).size)
    }

    @Test
    fun `stale preparation cannot replace a later durable job`() {
        Publisher(source, topic).publish(List(1100) { PublishRecord(byteArrayOf(1), byteArrayOf(1), partition=0) })
        seal(1)
        val entered = CountDownLatch(1)
        val release = CountDownLatch(1)
        val paused = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                if (method.name == "prepareStatement" && (args?.firstOrNull() as? String)?.startsWith("WITH prefix") == true) {
                    entered.countDown(); assertTrue(release.await(10, TimeUnit.SECONDS))
                }
                invoke(target, method, args)
            }
        }
        Executors.newSingleThreadExecutor().use { workers ->
            val old = workers.submit<CompactionJob?> { Compaction.prepare(paused, topic) }
            try {
                assertTrue(entered.await(10, TimeUnit.SECONDS))
                val first = Compaction.compact(source, topic)!!
                assertEquals(1L, first.id)
                val next = Compaction.prepare(source, topic)!!
                assertEquals(2L, next.id)
                release.countDown()
                assertNull(old.get(10, TimeUnit.SECONDS))
                transaction { Compaction.publish(it, topic, next) }
                assertEquals(listOf(1099L), offsets(0))
            } finally { release.countDown() }
        }
    }

    @Test
    fun `public consumers rebuild correctly as frontiers advance between sparse polls and restarts`() {
        publish(0, "a", "old"); publish(0, "b", "B"); publish(0, "a", null); publish(0, "c", "C")
        publish(1, "x", "X")
        seal(1)
        val group = GroupConfig("materializer", InitialOffset.EARLIEST)
        val state = mutableMapOf<String, String>()
        Consumer(source, topic, group).use { consumer ->
            val first = consumer.poll(maxRecords=1, wait=Duration.ZERO)
            apply(state, first.records)
            drain() // a=old disappears, but its later tombstone remains ahead of this cursor.
            consumer.commit(first)
            val second = consumer.poll(maxRecords=1, wait=Duration.ZERO)
            apply(state, second.records)
            consumer.commit(second)
        }
        publish(0, "b", "B2"); publish(0, "a", "A3")
        seal(2); drain()
        Consumer(source, topic, group).use { consumer ->
            while (true) {
                val batch = consumer.poll(maxRecords=1, maxBytes=8, wait=Duration.ZERO)
                if (batch.records.isEmpty()) break
                apply(state, batch.records); consumer.commit(batch)
            }
        }
        assertEquals(mapOf("a" to "A3", "b" to "B2", "c" to "C", "x" to "X"), state)
        // A new EARLIEST consumer gets the complete retained keyed state from empty state.
        val rebuilt = mutableMapOf<String,String>()
        Consumer(source, topic, GroupConfig("rebuilt", InitialOffset.EARLIEST)).use { consumer ->
            while (true) {
                val batch = consumer.poll(wait=Duration.ZERO)
                if (batch.records.isEmpty()) break
                apply(rebuilt,batch.records); consumer.commit(batch)
            }
        }
        assertEquals(state, rebuilt)
        Consumer(source, topic, GroupConfig("tail")).use { consumer ->
            assertTrue(consumer.poll(wait=Duration.ZERO).records.isEmpty())
            publish(0, "new", "N")
            val batch = consumer.poll(wait=Duration.ZERO)
            assertEquals("new", String(batch.records.single().key!!))
            consumer.commit(batch)
        }
    }

    @Test
    fun `uncommitted consumer batches replay after reassignment during compaction`() {
        publish(0, "a", "old"); publish(1, "b", "B"); publish(0, "a", null)
        seal(1)
        val group = GroupConfig("workers", InitialOffset.EARLIEST)
        Consumer(source, topic, group).use { a ->
            val old = a.poll(wait=Duration.ZERO)
            drain()
            Consumer(source, topic, group).use { b ->
                assertThrows(OwnershipLostException::class.java) { a.commit(old) }
                val replay = a.poll(wait=Duration.ZERO)
                val other = b.poll(wait=Duration.ZERO)
                assertEquals(setOf(0 to 1L,1 to 0L),(replay.records+other.records).map { it.partition to it.offset }.toSet())
                a.commit(replay); b.commit(other)
            }
        }
    }

    @Test
    fun `V8 upgrades existing compacted topics without resetting offsets or history`() {
        TestDatabase().use { legacy ->
            val ds = legacy.dataSource()
            Flyway.configure().dataSource(ds).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("7").load().migrate()
            val existing = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("existing", 1, true, Duration.ofHours(1))) }
            Publisher(ds, existing).publish(PublishRecord(byteArrayOf(1), byteArrayOf(2)))
            Jpgmq.initialize(ds)
            assertEquals(listOf("0"), legacy.query("SELECT next_offset FROM jpgmq.compaction_frontiers"))
            assertEquals(1L, Publisher(ds, existing).publish(PublishRecord(null, byteArrayOf(2))).offset)
            transaction(ds) { StorageWindows.provision(it, existing, 1) }
            transaction(ds) { StorageWindows.activate(it, existing, 1) }
            legacy.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE state='sealed'")
            Compaction.compact(ds, existing)
            PartitionReader(ds, existing).use { reader -> assertNull(reader.read(0,0).records.single().value) }
        }
    }

    @Test
    fun `invalid publication transactions constraints and exhausted job identity fail safely`() {
        publish(0, "a", "A"); seal(1)
        val job = Compaction.prepare(source, topic)!!
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { Compaction.publish(connection,topic,job) }
            connection.transactionIsolation=Connection.TRANSACTION_REPEATABLE_READ;connection.autoCommit=false
            assertThrows(IllegalArgumentException::class.java) { Compaction.publish(connection,topic,job) }
            connection.rollback()
        }
        assertThrows(SQLException::class.java) { database.execute("UPDATE jpgmq.compaction_frontiers SET next_offset=-1") }
        assertThrows(SQLException::class.java) { database.execute("INSERT INTO jpgmq.compaction_frontiers VALUES (${topic.id},2,0)") }
        assertThrows(SQLException::class.java) { database.execute("INSERT INTO jpgmq.compacted_${topic.id} VALUES (2,0,decode('01','hex'),DEFAULT,NULL,decode('0100000000','hex'),now())") }
        transaction { Compaction.publish(it,topic,job) }
        database.execute("DELETE FROM jpgmq.compaction_candidates;UPDATE jpgmq.compaction_state SET job_id=9223372036854775807")
        publish(0,"b","B");seal(2)
        assertThrows(ArithmeticException::class.java) { Compaction.prepare(source,topic) }
        assertEquals(listOf("0:1","1:0"),frontiers())
    }

    @Test
    fun `readiness failure rolls back candidates and enormous finite retention does not overflow`() {
        val huge = transaction { Jpgmq.createTopic(it,TopicConfig("huge",1,true,Duration.ofMillis(Long.MAX_VALUE))) }
        Publisher(source,huge).publish(PublishRecord(byteArrayOf(1),byteArrayOf(1)))
        transaction { StorageWindows.provision(it,huge,1) }
        transaction { StorageWindows.activate(it,huge,1) }
        assertNull(Compaction.prepare(source,huge))
        publish(0,"a","A");seal(1)
        database.execute("""
            CREATE FUNCTION public.reject_ready() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN IF NEW.status='ready' THEN RAISE EXCEPTION 'readiness failure'; END IF; RETURN NEW; END ${'$'}${'$'};
            CREATE TRIGGER reject_ready BEFORE UPDATE ON jpgmq.compaction_state FOR EACH ROW EXECUTE FUNCTION public.reject_ready()
        """.trimIndent())
        assertThrows(SQLException::class.java) { Compaction.prepare(source,topic) }
        assertEquals(listOf("building"),database.query("SELECT status FROM jpgmq.compaction_state WHERE topic_id=${topic.id}"))
        assertEquals(listOf("0"),database.query("SELECT count(*) FROM jpgmq.compaction_candidates"))
        database.execute("DROP TRIGGER reject_ready ON jpgmq.compaction_state")
        assertEquals(1L,Compaction.compact(source,topic)!!.id)
    }

    @Test
    fun `lost readiness commit response retains the complete staged job for recovery`() {
        publish(0,"a","old");publish(0,"a","new");seal(1)
        val lost = publicationFailure(afterCommit=true,marker="SET status='ready'")
        assertThrows(SQLException::class.java) { Compaction.prepare(lost,topic) }
        assertEquals(listOf("ready:1:1"),database.query("SELECT status||':'||job_id||':'||winner_count FROM jpgmq.compaction_state"))
        assertEquals(listOf("0:0","1:0"),frontiers())
        assertEquals(listOf(0L,1L),offsets(0))
        val recovered = Compaction.prepare(source,topic)!!
        assertEquals(1L,recovered.id)
        assertTrue(transaction { Compaction.publish(it,topic,recovered) })
        assertEquals(listOf(1L),offsets(0))
    }

    @Test
    fun `eligibility cannot skip uncovered history when seal times are not monotonic`() {
        publish(0,"old","must survive");seal(1)
        publish(0,"new","also survives");seal(2)
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()+interval '1 hour' WHERE topic_id=${topic.id} AND window_id=0")
        assertNull(Compaction.prepare(source,topic))
        assertEquals(listOf("0:0","1:0"),frontiers())
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND window_id=0")
        assertEquals(0L,Compaction.compact(source,topic)!!.window)
        assertEquals(1L,Compaction.compact(source,topic)!!.window)
        assertEquals(listOf(0L,1L),offsets(0))
        assertEquals(listOf("old","new"),read(0).map { String(it.key!!) })
    }

    @Test
    fun `successive polls retain necessary state when surviving values and tombstones repeatedly move forward`() {
        publish(0,"stable","S");publish(0,"gone","old");publish(0,"changing","old")
        seal(1);drain()
        val state=mutableMapOf<String,String>()
        val delivered=mutableListOf<Long>()
        Consumer(source,topic,GroupConfig("incremental",InitialOffset.EARLIEST)).use { consumer ->
            val first=consumer.poll(maxRecords=2,wait=Duration.ZERO)
            assertEquals(listOf(0L,1L),first.records.map { it.offset })
            apply(state,first.records);delivered.addAll(first.records.map { it.offset });consumer.commit(first)
            publish(0,"gone",null);publish(0,"changing","new")
            seal(2);drain()
            val deletion=consumer.poll(maxRecords=1,wait=Duration.ZERO)
            assertEquals(3L,deletion.records.single().offset)
            // Supersede both pending representatives before acknowledging the delivered tombstone.
            publish(0,"changing",null);publish(0,"gone","back")
            seal(3);drain()
            apply(state,deletion.records);delivered.addAll(deletion.records.map { it.offset });consumer.commit(deletion)
            while (true) {
                val batch=consumer.poll(maxRecords=1,wait=Duration.ZERO)
                if (batch.records.isEmpty()) break
                apply(state,batch.records);delivered.addAll(batch.records.map { it.offset });consumer.commit(batch)
            }
        }
        assertEquals(listOf(0L,1L,3L,5L,6L),delivered)
        assertEquals(mapOf("stable" to "S","gone" to "back"),state)
        assertEquals(state,mutableMapOf<String,String>().also { apply(it,read(0)) })
    }

    @Test
    fun `valid resumed progress preserves prior state but cannot rebuild lost state below its cursor`() {
        publish(0,"old-live","A");publish(0,"deleted","B")
        seal(1);drain()
        val config=GroupConfig("durable-state",InitialOffset.EARLIEST)
        val materialized=mutableMapOf<String,String>()
        Consumer(source,topic,config).use { consumer ->
            val batch=consumer.poll(wait=Duration.ZERO)
            apply(materialized,batch.records);consumer.commit(batch)
            assertEquals(mapOf(0 to 2L),batch.nextOffsets)
        }
        publish(0,"deleted",null);publish(0,"new-live","C")
        seal(2);drain()
        val emptyState=mutableMapOf<String,String>()
        Consumer(source,topic,config).use { consumer ->
            val batch=consumer.poll(wait=Duration.ZERO)
            assertEquals(listOf(2L,3L),batch.records.map { it.offset })
            apply(materialized,batch.records);apply(emptyState,batch.records);consumer.commit(batch)
        }
        assertEquals(mapOf("old-live" to "A","new-live" to "C"),materialized)
        assertEquals(mapOf("new-live" to "C"),emptyState)
        assertNotEquals(materialized,emptyState)
        assertEquals(materialized,mutableMapOf<String,String>().also { apply(it,read(0)) })
    }

    private fun publicationFailure(afterCommit: Boolean, marker: String="SET status='published'"): DataSource = object : DataSource by source {
        override fun getConnection(): Connection {
            var publishing = false
            var committed = false
            return proxy(source.connection) { target, method, args ->
                if (method.name == "prepareStatement" && (args?.firstOrNull() as? String)?.contains(marker) == true) publishing = true
                val result = invoke(target,method,args)
                if (method.name == "commit" && publishing) {
                    committed = true
                    if (afterCommit) throw SQLException("lost commit response", "08006")
                }
                if (method.name == "close" && committed && !afterCommit) throw SQLException("cleanup failed", "08006")
                result
            }
        }
    }
    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { createStatement().use { it.execute("SET application_name='$name'") } }
    }
    private fun pid(connection: Connection): Int = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next();rows.getInt(1) } }
    private fun awaitBlocked(name: String, blocker: Int) {
        val deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime()<deadline) {
            if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single()!="0") return
            Thread.yield()
        }
        fail<Unit>("Expected blocked backend $name")
    }
    private fun bindRead(statement: PreparedStatement) {
        statement.setInt(1,0);statement.setLong(2,0);statement.setInt(3,10);statement.setInt(4,0);statement.setLong(5,1024);statement.setBoolean(6,true)
    }
    private fun publish(partition: Int, key: String, value: String?) = Publisher(source, topic).publish(PublishRecord(value?.toByteArray(),key.toByteArray(),partition=partition))
    private fun seal(window: Long) {
        transaction { StorageWindows.provision(it,topic,window) }
        transaction { StorageWindows.activate(it,topic,window) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='sealed'")
    }
    private fun drain() { var jobs=0;while (Compaction.compact(source,topic)!=null) { check(++jobs<100) } }
    private fun read(partition: Int): List<ConsumerRecord> = PartitionReader(source,topic).use { it.read(partition,0,ReadLimits(10000,64L*1024*1024)).records }
    private fun offsets(partition: Int) = read(partition).map { it.offset }
    private fun frontiers() = database.query("SELECT partition_id||':'||next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id} ORDER BY partition_id")
    private fun apply(state: MutableMap<String,String>, records: List<ConsumerRecord>) {
        records.forEach { record -> val key=String(record.key!!); if(record.value==null)state.remove(key) else state[key]=String(record.value) }
    }
    private fun <T> transaction(ds: DataSource=source, action: (Connection)->T): T = ds.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } }
        catch (error: Throwable) { try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) };throw error }
    }
    private fun proxy(connection: Connection, action: (Connection,java.lang.reflect.Method,Array<out Any?>?)->Any?): Connection =
        Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args -> action(connection,method,args) } as Connection
    private fun invoke(target: Connection, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? =
        try { method.invoke(target,*(args?:emptyArray())) } catch (error: InvocationTargetException) { throw error.targetException }
}
