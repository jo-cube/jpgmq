package jpgmq

import org.flywaydb.core.Flyway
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
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

class TombstoneExpirationIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val consumers = mutableListOf<Consumer>()
    private val group = GroupConfig("view", InitialOffset.EARLIEST, Duration.ofDays(1))

    @BeforeEach
    fun initialize() {
        database = TestDatabase(); source = database.dataSource(); Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("state", 2, true, Duration.ofHours(1))) }
    }

    @AfterEach
    fun cleanup() {
        try { consumers.forEach { close(it) } } finally { database.close() }
    }

    @Test
    fun `eligible base tombstones expire while old live values offsets and raw history remain unchanged`() {
        seed()
        val raw = rawRecords()
        val live = database.query("SELECT record_offset||':'||encode(value,'hex')||':'||appended_at FROM jpgmq.compacted_${topic.id} WHERE value IS NOT NULL")
        assertEquals(1, expire())
        assertEquals(3L, boundary())
        assertEquals(4L, end())
        assertEquals(listOf("0", "0"), database.query("SELECT next_offset::text FROM jpgmq.replay_floors ORDER BY partition_id"))
        assertEquals(listOf("4", "0"), database.query("SELECT next_offset::text FROM jpgmq.compaction_frontiers ORDER BY partition_id"))
        assertEquals(raw, rawRecords())
        assertEquals(live, database.query("SELECT record_offset||':'||encode(value,'hex')||':'||appended_at FROM jpgmq.compacted_${topic.id} WHERE value IS NOT NULL"))
        assertEquals(0, expire())
        assertThrows(DeletionHistoryGapException::class.java) { PartitionReader(source, topic).use { it.read(0, 0) } }
        val fresh = bootstrap()
        val rebuilt = finish(fresh)
        assertEquals(listOf(0L, 3L), rebuilt.map { it.offset })
        assertEquals(setOf("live", "recent"), rebuilt.map { String(it.key!!) }.toSet())
        assertEquals(listOf("true", "true"), database.query("SELECT (bootstrap_deletion_offset IS NULL)::text FROM jpgmq.group_assignments"))
    }

    @Test
    fun `eligibility uses original append age and honors finite boundaries without interval overflow`() {
        publish("gone", null); rotate(1); drain()
        assertEquals(0, expire()) // Old seal does not make the recently appended deletion old.
        database.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()+interval '1 day'")
        assertEquals(0, expire())
        age()
        transaction { connection ->
            connection.prepareStatement(expireTombstonesSql(topic.id)).use { statement ->
                statement.setInt(1, 0); statement.setInt(2, 1000); statement.setLong(3, Long.MAX_VALUE)
                statement.executeQuery().use { assertFalse(it.next()) }
            }
        }
        database.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=statement_timestamp()-interval '1 hour'")
        assertEquals(1, expire()) // Equality satisfies the minimum lifetime.
        assertEquals(1L, boundary())
    }

    @Test
    fun `unlimited and noncompacted topics keep their established policies`() {
        val unlimited = transaction { Jpgmq.createTopic(it, TopicConfig("forever", 1, true)) }
        Publisher(source, unlimited).publish(PublishRecord(null, byteArrayOf(1)))
        transaction { StorageWindows.provision(it, unlimited, 1) }; transaction { StorageWindows.activate(it, unlimited, 1) }
        assertNull(Compaction.compact(source, unlimited))
        assertEquals(0, TombstoneExpiration.expire(source, unlimited, 0))
        assertNull(PartitionReader(source, unlimited).use { it.read(0, 0).records.single().value })
        val plain = transaction { Jpgmq.createTopic(it, TopicConfig("plain", 1)) }
        assertThrows(IllegalArgumentException::class.java) { TombstoneExpiration.expire(source, plain, 0) }
    }

    @Test
    fun `old source versions and already prepared compaction cannot resurrect expired tombstones`() {
        publish("key", "old"); publish("key", null); rotate(1); drain(); age()
        publish("other", "O"); publish("key", "back"); rotate(2)
        val job = checkNotNull(Compaction.prepare(source, topic))
        assertEquals(2L, job.startOffset)
        assertEquals(1, expire())
        assertTrue(transaction { Compaction.publish(it, topic, job) })
        assertFalse(transaction { Compaction.publish(it, topic, job) })
        val records = finish(bootstrap())
        assertEquals(listOf("other", "key"), records.map { String(it.key!!) })
        assertEquals(listOf("O", "back"), records.map { String(it.value!!) })
        assertEquals(0, expire())
        assertEquals(2L, boundary())
        assertTrue(Retention.reclaim(source, topic))
    }

    @Test
    fun `superseding a tombstone before expiration preserves the newer nonnull version`() {
        publish("key", null); rotate(1); drain(); age()
        publish("key", "reborn"); rotate(2); drain()
        assertEquals(0, expire()); assertEquals(0L, boundary())
        assertEquals(listOf("reborn"), finish(bootstrap()).map { String(it.value!!) })
    }

    @Test
    fun `lagging continuation and an empty poll fail rather than silently retaining deleted state`() {
        publish("gone", null); rotate(1); drain(); age()
        val consumer = continuation()
        initializeProgress(consumer)
        assertEquals(1, expire())
        val failure = assertThrows(DeletionHistoryGapException::class.java) { consumer.poll(wait = Duration.ZERO) }
        assertEquals(topic.id, failure.topicId); assertEquals(0, failure.partition)
        assertEquals("view", failure.group); assertEquals(0L, failure.committedOffset); assertEquals(1L, failure.deletionBoundary)
        assertEquals(listOf("0", "0"), positions())
    }

    @Test
    fun `outstanding multi partition batch cannot bridge invalid history and commits nothing`() {
        seed(); publish("p1", "V", 1)
        val consumer = continuation()
        val batch = consumer.poll(wait = Duration.ZERO)
        assertEquals(setOf(0, 1), batch.nextOffsets.keys)
        assertEquals(1, expire())
        val failure = assertThrows(DeletionHistoryGapException::class.java) { consumer.commit(batch) }
        assertEquals(0L, failure.committedOffset)
        assertEquals(listOf("0", "0"), positions())
    }

    @Test
    fun `acknowledged continuation at the boundary resumes through restart and reassignment`() {
        seed()
        val first = continuation()
        first.commit(first.poll(wait = Duration.ZERO))
        assertEquals(1, expire())
        close(first)
        val second = continuation()
        val third = continuation()
        assertTrue(second.poll(wait = Duration.ZERO).records.isEmpty())
        assertTrue(third.poll(wait = Duration.ZERO).records.isEmpty())
        publish("live", "next")
        close(second)
        val batch = third.poll(wait = Duration.ZERO)
        assertEquals(listOf(4L), batch.records.map { it.offset }); third.commit(batch)
    }

    @Test
    fun `explicit reset clears bootstrap authority and latest is a deliberate lossy recovery`() {
        seed()
        val old = continuation(); initializeProgress(old)
        expire()
        assertThrows(DeletionHistoryGapException::class.java) { old.poll(wait = Duration.ZERO) }; close(old)
        assertEquals(mapOf(0 to 0L), transaction { Jpgmq.resetOffsets(it, group.name, setOf(0), InitialOffset.EARLIEST) })
        val zero = continuation()
        assertThrows(DeletionHistoryGapException::class.java) { zero.poll(wait = Duration.ZERO) }; close(zero)
        assertEquals(mapOf(0 to 4L), transaction { Jpgmq.resetOffsets(it, group.name, setOf(0), InitialOffset.LATEST) })
        val latest = continuation(); assertTrue(latest.poll(wait = Duration.ZERO).records.isEmpty()); close(latest)
        val rebuilt = bootstrap()
        assertEquals(listOf(0L, 3L), finish(rebuilt).map { it.offset })
    }

    @Test
    fun `a valid rebuilding prefix protects tombstones until its explicit completion`() {
        seed()
        val consumer = bootstrap()
        val first = consumer.poll(maxRecords = 1, wait = Duration.ZERO)
        consumer.commit(first)
        assertEquals(listOf(0L), first.records.map { it.offset })
        assertEquals(0, expire())
        publish("live", "new"); rotate(2)
        assertNull(Compaction.compact(source, topic))
        consumer.renewBootstrap()
        val rest = finish(consumer)
        assertTrue(rest.any { it.value == null })
        assertEquals(1, expire())
        drain()
        val later = consumer.poll(wait = Duration.ZERO)
        assertEquals(listOf(4L), later.records.map { it.offset }); consumer.commit(later)
    }

    @Test
    fun `expired bootstrap releases deletion protection and a fresh rebuild captures the new boundary`() {
        seed()
        val consumer = bootstrap()
        val batch = consumer.poll(maxRecords = 1, wait = Duration.ZERO)
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()-interval '1 second'")
        assertEquals(1, expire())
        assertThrows(BootstrapExpiredException::class.java) { consumer.commit(batch) }
        close(consumer)
        assertThrows(BootstrapExpiredException::class.java) { Consumer.resumeBootstrap(source, topic, group) }
        val fresh = bootstrap()
        assertEquals(listOf("3", "0"), database.query("SELECT bootstrap_deletion_offset::text FROM jpgmq.group_assignments ORDER BY partition_id"))
        assertEquals(listOf(0L, 3L), finish(fresh, 1).map { it.offset })
    }

    @Test
    fun `new bootstrap after prior expiry preserves old live base records across crash resume and reassignment`() {
        seed(); expire()
        val first = bootstrap()
        val batch = first.poll(maxRecords = 1, wait = Duration.ZERO)
        assertEquals(0L, batch.records.single().offset)
        first.commit(batch); close(first)
        val resumed = Consumer.resumeBootstrap(source, topic, group).also(consumers::add)
        val peer = Consumer.resumeBootstrap(source, topic, group).also(consumers::add)
        close(resumed)
        val rest = finish(peer)
        assertEquals(listOf(3L), rest.map { it.offset })
        assertTrue(peer.bootstrapProgress().values.all { it.complete })
    }

    @Test
    fun `one protected group does not protect other partitions or topics and expiration never changes group cursors`() {
        seed(); publish("p1", null, 1); rotate(2); drain(); age()
        val protected = bootstrap()
        val partial = protected.poll(maxRecords = 1, wait = Duration.ZERO); protected.commit(partial)
        val peerGroup = group.copy(name = "peer")
        val peer = Consumer.bootstrap(source, topic, peerGroup).also(consumers::add)
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()-interval '1 second' WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='view')")
        assertEquals(0, expire()) // Peer still protects p0.
        assertEquals(0, expire(1))
        close(peer)
        transaction { Jpgmq.resetOffsets(it, peerGroup.name, setOf(1), InitialOffset.LATEST) }
        assertEquals(1, expire(1))
        assertEquals(0L, boundary()); assertEquals(1L, boundary(1))
        assertEquals(listOf("1", "0"), positions())
        val other = transaction { Jpgmq.createTopic(it, TopicConfig("other", 1, true, Duration.ofMillis(1))) }
        Publisher(source, other).publish(PublishRecord(null, byteArrayOf(1)))
        transaction { StorageWindows.provision(it, other, 1) }; transaction { StorageWindows.activate(it, other, 1) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 day' WHERE topic_id=${other.id} AND state='sealed'")
        Compaction.compact(source, other)
        assertEquals(1, TombstoneExpiration.expire(source, other, 0))
        assertEquals(0L, boundary())
    }

    @Test
    fun `locked expired protection is retained until the transaction ends`() {
        seed(); val consumer = bootstrap()
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()-interval '1 second'")
        source.connection.use { connection ->
            connection.autoCommit = false
            connection.createStatement().use { statement -> statement.executeQuery("SELECT group_id FROM jpgmq.group_assignments WHERE partition_id=0 FOR NO KEY UPDATE").use { while (it.next()) { } } }
            assertEquals(0, expire()); assertEquals(0L, boundary())
            connection.commit()
        }
        assertEquals(1, expire())
        assertThrows(BootstrapExpiredException::class.java) { consumer.poll(wait = Duration.ZERO) }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `expiration waits for a validated transaction then invalidates only after atomic commit`(commit: Boolean) {
        seed()
        val executor = Executors.newSingleThreadExecutor()
        try {
            source.connection.use { connection ->
                connection.autoCommit = false
                val records = PartitionReader(source, topic).use { it.read(connection, 0, 0, ReadLimits()) }
                assertTrue(records.records.any { it.value == null })
                val future = executor.submit<Int> { TombstoneExpiration.expire(named("expire-wait"), topic, 0) }
                awaitBlocked("expire-wait", pid(connection))
                // Neither the deletion nor H can publish while a validated read pins this partition.
                assertEquals(0L, boundary())
                if (commit) connection.commit() else connection.rollback()
                assertEquals(1, future.get(10, TimeUnit.SECONDS))
            }
        } finally { executor.shutdownNow() }
        assertThrows(DeletionHistoryGapException::class.java) { PartitionReader(source, topic).use { it.read(0, 0) } }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `a reader queued behind expiration sees deletion and invalidity together or neither`(commit: Boolean) {
        seed()
        val consumer = continuation(); initializeProgress(consumer)
        val executor = Executors.newSingleThreadExecutor()
        try {
            source.connection.use { connection ->
                connection.autoCommit = false
                assertEquals(1, TombstoneExpiration.expire(connection, topic, 0))
                assertEquals(0L, boundary())
                val future = executor.submit<Any> { try { consumer.poll(wait = Duration.ZERO) } catch (error: Throwable) { error } }
                awaitBlocked("jpgmq-integration-test", pid(connection), exclude = pid(connection))
                if (commit) connection.commit() else connection.rollback()
                val result = future.get(10, TimeUnit.SECONDS)
                if (commit) assertInstanceOf(DeletionHistoryGapException::class.java, result)
                else { assertInstanceOf(ConsumerBatch::class.java, result); assertTrue((result as ConsumerBatch).records.any { it.value == null }) }
            }
        } finally { executor.shutdownNow() }
    }

    @Test
    fun `a completion transaction releases protection atomically before expiration may proceed`() {
        seed()
        val consumer = bootstrap(); val batch = consumer.poll(wait = Duration.ZERO)
        source.connection.use { connection ->
            connection.autoCommit = false
            GroupProgress.commit(connection, member(consumer), batch.commits, batch.bootstrapCompletions)
            assertEquals(0, expire())
            connection.commit()
        }
        assertEquals(1, expire())
        assertTrue(consumer.bootstrapProgress().values.all { it.complete })
    }

    @Test
    fun `simultaneous bounded workers delete each tombstone once and keep the boundary monotonic`() {
        repeat(9) { publish("gone$it", null) }; rotate(1); drain(); age()
        val executor = Executors.newFixedThreadPool(2)
        try {
            val futures = List(2) { executor.submit<Int> { expire(limit = 3) } }
            assertEquals(listOf(3, 3), futures.map { it.get(10, TimeUnit.SECONDS) })
            val before = boundary()
            assertEquals(3, expire(limit = 3)); assertTrue(boundary() >= before)
            assertEquals(9L, boundary()); assertEquals(0, expire())
        } finally { executor.shutdownNow() }
    }

    @Test
    fun `SQL failure after deletion rolls back both tombstones and invalidity`() {
        seed()
        database.execute("""
            CREATE FUNCTION jpgmq.reject_history() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'injected boundary failure'; END $$;
            CREATE TRIGGER reject_history BEFORE UPDATE ON jpgmq.replay_floors
            FOR EACH ROW EXECUTE FUNCTION jpgmq.reject_history()
        """.trimIndent())
        assertThrows(SQLException::class.java) { expire() }
        assertEquals(0L, boundary()); assertEquals(1L, tombstones())
        database.execute("DROP TRIGGER reject_history ON jpgmq.replay_floors")
        assertEquals(1, expire())
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `lost expiration replies are safe whether the server committed or rolled back`(committed: Boolean) {
        seed()
        val once = AtomicBoolean(true)
        val broken = faultSource { connection, method, args ->
            if (method.name == "commit" && once.compareAndSet(true, false)) {
                if (committed) connection.commit()
                throw SQLException("lost expiration response", "08006")
            }
            invoke(connection, method, args)
        }
        assertEquals("08006", assertThrows(SQLException::class.java) { TombstoneExpiration.expire(broken, topic, 0) }.sqlState)
        assertEquals(if (committed) 3L else 0L, boundary())
        assertEquals(if (committed) 0L else 1L, tombstones())
        assertEquals(if (committed) 0 else 1, expire())
        assertEquals(3L, boundary()); assertEquals(0L, tombstones())
    }

    @Test
    fun `backend loss restores staged deletion and boundary and retry recovers`() {
        seed()
        source.connection.use { connection ->
            connection.autoCommit = false
            assertEquals(1, TombstoneExpiration.expire(connection, topic, 0))
            database.execute("SELECT pg_terminate_backend(${pid(connection)})")
            assertThrows(SQLException::class.java) { connection.commit() }
        }
        assertEquals(0L, boundary()); assertEquals(1L, tombstones())
        assertEquals(1, expire())
    }

    @Test
    fun `canceling an expiration lock wait leaves no deletion and publishing stays independent`() {
        seed()
        val executor = Executors.newSingleThreadExecutor()
        try {
            source.connection.use { connection ->
                connection.autoCommit = false
                ReplayFloors.forTopic(connection, topic.id, mapOf(0 to 0L)) {}
                val future = executor.submit<Throwable?> {
                    try { TombstoneExpiration.expire(named("cancel-expire"), topic, 0); null } catch (error: Throwable) { error }
                }
                awaitBlocked("cancel-expire", pid(connection))
                assertEquals(4L, publish("active", "V").offset)
                database.execute("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND application_name='cancel-expire'")
                assertEquals("57014", (future.get(10, TimeUnit.SECONDS) as SQLException).sqlState)
                connection.commit()
            }
        } finally { executor.shutdownNow() }
        assertEquals(0L, boundary()); assertEquals(1L, tombstones()); assertEquals(1, expire())
    }

    @Test
    fun `expiry failure and savepoint rollback preserve caller transaction ownership`() {
        seed()
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { TombstoneExpiration.expire(connection, topic, 0) }
            connection.autoCommit = false
            val savepoint = connection.setSavepoint()
            assertEquals(1, TombstoneExpiration.expire(connection, topic, 0))
            connection.rollback(savepoint)
            assertFalse(connection.isClosed); assertFalse(connection.autoCommit)
            connection.commit()
        }
        assertEquals(0L, boundary()); assertEquals(1L, tombstones())
        assertThrows(IllegalArgumentException::class.java) { expire(-1) }
        assertThrows(IllegalArgumentException::class.java) { expire(limit = 0) }
        assertThrows(IllegalArgumentException::class.java) { expire(limit = 1001) }
        source.connection.use { connection ->
            connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ; connection.autoCommit = false
            assertThrows(IllegalArgumentException::class.java) { TombstoneExpiration.expire(connection, topic, 0) }; connection.rollback()
        }
    }

    @Test
    fun `V11 upgrades bootstrap qualification and existing bases without changing progress`() {
        TestDatabase().use { old ->
            val ds = old.dataSource()
            Flyway.configure().dataSource(ds).defaultSchema("jpgmq").schemas("jpgmq").locations("classpath:jpgmq/db/migration").target("10").load().migrate()
            val t = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("legacy", 1, true)) }
            transaction(ds) { ConsumerGroups.create(it, t, group) }
            old.execute("UPDATE jpgmq.group_assignments SET next_offset=0,bootstrap_target=0,bootstrap_valid_until=clock_timestamp()+interval '1 hour'")
            Jpgmq.initialize(ds)
            assertEquals(listOf("0:0:0:false:0"), old.query("SELECT next_offset||':'||bootstrap_target||':'||bootstrap_deletion_offset||':'||bootstrap_complete||':'||generation FROM jpgmq.group_assignments"))
            assertEquals(listOf("0:0"), old.query("SELECT next_offset||':'||deletion_offset FROM jpgmq.replay_floors"))
            assertEquals(listOf("1"), old.query("SELECT count(*) FROM pg_indexes WHERE schemaname='jpgmq' AND indexname='compacted_${t.id}_tombstones'"))
        }
    }

    @Test
    fun `new latest groups skip existing state while ordinary earliest groups need explicit rebuilding`() {
        seed(); expire()
        val latest = Consumer(source, topic, group.copy(name = "latest", initialOffset = InitialOffset.LATEST)).also(consumers::add)
        assertTrue(latest.poll(wait = Duration.ZERO).records.isEmpty())
        val earliest = continuation()
        assertThrows(DeletionHistoryGapException::class.java) { earliest.poll(wait = Duration.ZERO) }
        close(earliest)
        publish("new", "N")
        val batch = latest.poll(wait = Duration.ZERO)
        assertEquals(listOf(4L), batch.records.map { it.offset }); latest.commit(batch)
    }

    @Test
    fun `an expired high offset invalidates conservatively without skipping older live or unexpired tombstone records`() {
        publish("live", "L"); publish("young", null); publish("old", null)
        rotate(1); drain()
        database.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()-interval '2 hours' WHERE record_offset=2")
        assertEquals(1, expire()); assertEquals(3L, boundary())
        val rebuilt = finish(bootstrap(), 1)
        assertEquals(listOf(0L, 1L), rebuilt.map { it.offset }); assertNull(rebuilt.last().value)
        age(); assertEquals(1, expire()); assertEquals(3L, boundary()) // Later cleanup never lowers H.
    }

    @Test
    fun `maximum exclusive deletion boundary does not overflow and empty bootstrap still needs proof`() {
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=9223372036854775806 WHERE topic_id=${topic.id} AND partition_id=0")
        publish("last", null); rotate(1); drain(); age()
        assertEquals(1, expire()); assertEquals(Long.MAX_VALUE, boundary())
        val consumer = bootstrap()
        val empty = consumer.poll(wait = Duration.ZERO)
        assertTrue(empty.records.isEmpty()); assertEquals(Long.MAX_VALUE, empty.nextOffsets.getValue(0))
        assertFalse(consumer.bootstrapProgress().getValue(0).complete)
        consumer.commit(empty); assertTrue(consumer.bootstrapProgress().values.all { it.complete })
    }

    @Test
    fun `bounded indexed expiration measures modest WAL and leaves unrelated live tuples untouched as an ordinary role`() {
        database.execute("REVOKE CREATE ON DATABASE ${database.name} FROM ${database.name}")
        assertEquals(listOf("false"), database.query("SELECT (rolsuper OR rolcreaterole OR rolcreatedb OR rolreplication OR rolbypassrls)::text FROM pg_roles WHERE rolname=current_user"))
        assertEquals(listOf("plpgsql"), database.query("SELECT extname FROM pg_extension"))
        val random = java.util.Random(42)
        fun bytes(size: Int) = ByteArray(size).also(random::nextBytes)
        val inputs = List(128) { PublishRecord(bytes(4096), "live$it".toByteArray(), partition = 0) } +
            List(32) { PublishRecord(null, "gone$it".toByteArray(), listOf(Header("binary", bytes(4096))), partition = 0) }
        Publisher(source, topic).publish(inputs); rotate(1); drain(); age()
        database.execute("ANALYZE jpgmq.compacted_${topic.id}")
        val liveBefore = database.query("SELECT record_offset||':'||ctid||':'||xmin::text||':'||md5(value) FROM jpgmq.compacted_${topic.id} WHERE value IS NOT NULL ORDER BY record_offset")
        fun sizes() = database.query("SELECT pg_relation_size('jpgmq.compacted_${topic.id}')||':'||pg_indexes_size('jpgmq.compacted_${topic.id}')||':'||pg_total_relation_size('jpgmq.compacted_${topic.id}')").single()
        val before = sizes()
        val plan = database.query("""
            EXPLAIN (ANALYZE,BUFFERS) SELECT partition_id,record_offset,appended_at FROM jpgmq.compacted_${topic.id}
            WHERE partition_id=0 AND value IS NULL ORDER BY appended_at,record_offset LIMIT 8
        """.trimIndent()).joinToString("\n")
        assertTrue(plan.contains("compacted_${topic.id}_tombstones"), plan)
        val statements = java.util.concurrent.atomic.AtomicInteger()
        val measured = faultSource { connection, method, args ->
            if (method.name == "prepareStatement" || method.name == "createStatement") statements.incrementAndGet()
            invoke(connection, method, args)
        }
        val wal = database.query("SELECT pg_current_wal_insert_lsn()::text").single()
        val elapsed = List(4) {
            val start = System.nanoTime()
            assertEquals(8, TombstoneExpiration.expire(measured, topic, 0, 8))
            (System.nanoTime() - start) / 1_000_000.0
        }
        val walBytes = database.query("SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)::text").single()
        assertEquals(24, statements.get())
        assertEquals(0L, tombstones()); assertEquals(160L, boundary())
        assertEquals(liveBefore, database.query("SELECT record_offset||':'||ctid||':'||xmin::text||':'||md5(value) FROM jpgmq.compacted_${topic.id} WHERE value IS NOT NULL ORDER BY record_offset"))
        val after = sizes()
        val stats = database.query("SELECT n_tup_upd||':'||n_tup_del||':'||n_dead_tup FROM pg_stat_user_tables WHERE relname='compacted_${topic.id}'").single()
        source.connection.use { connection -> connection.createStatement().use { it.execute("VACUUM (ANALYZE) jpgmq.compacted_${topic.id}") } }
        val vacuum = sizes()
        val rebuilt = bootstrap(); assertEquals(128, finish(rebuilt).size)
        val output = java.nio.file.Path.of("build/tombstone-expiration")
        java.nio.file.Files.createDirectories(output)
        java.nio.file.Files.writeString(output.resolve("diagnostic.txt"), """
            PostgreSQL ${database.query("SHOW server_version").single()}; ordinary application role; 128 live values x 4096 bytes, 32 tombstones x 4096-byte binary headers
            durability fsync:synchronous_commit:full_page_writes=${database.query("SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')").single()}
            4 complete operations x 8 tombstones; explicit statements=${statements.get()}; elapsed_ms=$elapsed
            approximate cluster WAL bytes=$walBytes
            base heap:index:total bytes before=$before after=$after after_standard_vacuum=$vacuum
            base updates:deletes:estimated_dead=$stats
            surviving live ctid/xmin/value hashes unchanged; full explicit bootstrap returned 128 records
            Oldest-prefix plan:
            $plan
        """.trimIndent() + "\n")
    }

    private fun seed() {
        publish("live", "L"); publish("gone", "old"); publish("gone", null); publish("recent", "R")
        rotate(1); drain(); age()
    }
    private fun publish(key: String, value: String?, partition: Int = 0) = Publisher(source, topic).publish(PublishRecord(value?.toByteArray(), key.toByteArray(), partition = partition))
    private fun rotate(id: Long) {
        transaction { StorageWindows.provision(it, topic, id) }; transaction { StorageWindows.activate(it, topic, id) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE state='sealed'")
    }
    private fun drain() { var n = 0; while (Compaction.compact(source, topic) != null) check(++n < 100) }
    private fun age() = database.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()-interval '2 hours' WHERE value IS NULL")
    private fun expire(partition: Int = 0, limit: Int = 1000) = TombstoneExpiration.expire(source, topic, partition, limit)
    private fun boundary(partition: Int = 0) = database.query("SELECT deletion_offset::text FROM jpgmq.replay_floors WHERE topic_id=${topic.id} AND partition_id=$partition").single().toLong()
    private fun end() = database.query("SELECT next_offset::text FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} AND partition_id=0").single().toLong()
    private fun tombstones() = database.query("SELECT count(*) FROM jpgmq.compacted_${topic.id} WHERE value IS NULL").single().toLong()
    private fun rawRecords() = database.query("SELECT partition_id||':'||record_offset||':'||encode(key,'hex')||':'||coalesce(encode(value,'hex'),'NULL') FROM jpgmq.topic_${topic.id} ORDER BY partition_id,record_offset")
    private fun positions() = database.query("SELECT next_offset::text FROM jpgmq.group_assignments WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='view') ORDER BY partition_id")
    private fun bootstrap() = Consumer.bootstrap(source, topic, group).also(consumers::add)
    private fun continuation() = Consumer(source, topic, group).also(consumers::add)
    private fun member(consumer: Consumer) = GroupMember(database.query("SELECT id::text FROM jpgmq.consumer_groups WHERE name='view'").single().toLong(), consumer.memberId)
    private fun initializeProgress(consumer: Consumer) = transaction { connection ->
        val member = member(consumer)
        GroupProgress.initialize(connection, member, checkNotNull(ConsumerGroups.lockAssignments(connection, member)))
    }
    private fun finish(consumer: Consumer, maxRecords: Int = 256): List<ConsumerRecord> = buildList {
        var n = 0
        while (consumer.bootstrapProgress().values.any { !it.complete }) {
            val batch = consumer.poll(maxRecords = maxRecords, wait = Duration.ZERO)
            addAll(batch.records); consumer.commit(batch); check(++n < 100)
        }
    }
    private fun close(consumer: Consumer) { try { consumer.close() } catch (error: ConsumerFailedException) { assertNotNull(consumer.failure, error.toString()) } }
    private fun <T> transaction(ds: DataSource = source, action: (Connection) -> T): T = ds.connection.use { connection ->
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } } catch (error: Throwable) { try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }; throw error }
    }
    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { createStatement().use { it.execute("SET application_name='$name'") } }
    }
    private fun pid(connection: Connection) = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next(); rows.getInt(1) } }
    private fun awaitBlocked(name: String, blocker: Int, exclude: Int = -1) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND pid<>$exclude AND $blocker=ANY(pg_blocking_pids(pid))").single() != "0") return
            Thread.yield()
        }
        fail<Unit>("Expected blocked $name")
    }
    private fun faultSource(action: (Connection, java.lang.reflect.Method, Array<out Any?>?) -> Any?): DataSource = object : DataSource by source {
        override fun getConnection(): Connection {
            val connection = source.connection
            return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args -> action(connection, method, args) } as Connection
        }
    }
    private fun invoke(connection: Connection, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? =
        try { method.invoke(connection, *(args ?: emptyArray())) } catch (error: InvocationTargetException) { throw error.targetException }
}
