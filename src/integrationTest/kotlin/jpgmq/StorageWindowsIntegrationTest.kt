package jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

class StorageWindowsIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("windows", 4)) }
    }

    @AfterEach
    fun cleanup() {
        if (::database.isInitialized) database.close()
    }

    @Test
    fun `initial window and consecutive rotations preserve offsets and capture all partition ends`() {
        assertEquals(listOf("0:active:true:true:true"), states())
        val publisher = Publisher(source, topic)
        for (window in 1L..4L) {
            publisher.publish(List(7) { PublishRecord(byteArrayOf(window.toByte()), partition = it % 3) })
            assertTrue(transaction { StorageWindows.provision(it, topic, window) })
            assertFalse(transaction { StorageWindows.provision(it, topic, window) })
            assertEquals(window - 1, active())
            assertTrue(transaction { StorageWindows.activate(it, topic, window) })
            assertFalse(transaction { StorageWindows.activate(it, topic, window) })
            assertEquals(window, active())
            assertEquals(listOf("${3 * window}", "${2 * window}", "${2 * window}", "0"), ends(window - 1))
        }
        assertFalse(transaction { StorageWindows.activate(it, topic, 1) })
        assertFalse(transaction { StorageWindows.provision(it, topic, 1) })
        assertEquals(listOf("0:sealed:true:true:false", "1:sealed:true:true:false", "2:sealed:true:true:false", "3:sealed:true:true:false", "4:active:true:true:true"), states())
        assertEquals(listOf("5"), database.query("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass"))
        assertEquals(listOf("5"), database.query("""
            SELECT count(*) FROM pg_inherits p JOIN pg_index i ON i.indrelid=p.inhrelid
            WHERE p.inhparent='jpgmq.topic_${topic.id}'::regclass
        """.trimIndent()))
        PartitionReader(source, topic).use { reader ->
            repeat(3) { partition ->
                val expected = if (partition == 0) 12 else 8
                val records = reader.read(partition, 0).records
                assertEquals((0L until expected.toLong()).toList(), records.map { it.offset })
            }
            assertTrue(reader.read(3, 0).records.isEmpty())
        }
    }

    @Test
    fun `concurrent explicit targets provision and activate exactly once`() {
        val barrier = CyclicBarrier(8)
        Executors.newFixedThreadPool(8).use { workers ->
            val results = List(8) {
                workers.submit<Pair<Boolean, Boolean>> {
                    barrier.await(10, TimeUnit.SECONDS)
                    val created = transaction { StorageWindows.provision(it, topic, 1) }
                    created to transaction { StorageWindows.activate(it, topic, 1) }
                }
            }.map { it.get(20, TimeUnit.SECONDS) }
            assertEquals(1, results.count { it.first })
            assertEquals(1, results.count { it.second })
        }
        assertEquals(1L, active())
        assertEquals(listOf("0", "0", "0", "0"), ends(0))
        assertEquals(2, states().size)
    }

    @Test
    fun `provisioning and activation preserve caller rollback and savepoint ownership`() {
        source.connection.use { connection ->
            connection.autoCommit = false
            assertTrue(StorageWindows.provision(connection, topic, 1))
            assertFalse(connection.isClosed)
            connection.rollback()
        }
        assertEquals(listOf(""), database.query("SELECT coalesce(to_regclass('jpgmq.topic_${topic.id}_w1')::text,'')"))
        assertEquals(1, states().size)
        transaction { StorageWindows.provision(it, topic, 1) }
        source.connection.use { connection ->
            connection.autoCommit = false
            val savepoint = connection.setSavepoint()
            assertTrue(StorageWindows.activate(connection, topic, 1))
            assertEquals(0L, active()) // Another connection still sees the old committed lifecycle.
            connection.rollback(savepoint)
            connection.commit()
            assertFalse(connection.isClosed)
        }
        assertEquals(0L, active())
        assertTrue(ends(0).isEmpty())
        assertEquals(listOf("0:active:true:true:true", "1:prepared:true:false:true"), states())
        transaction { StorageWindows.activate(it, topic, 1) }
    }

    @Test
    fun `DDL failure rolls back physical provisioning and metadata then retry succeeds`() {
        database.executeAsAdmin("""
            CREATE FUNCTION public.reject_attach() RETURNS event_trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'attach rejected' USING ERRCODE='23514'; END $$;
            CREATE EVENT TRIGGER reject_attach ON ddl_command_end WHEN TAG IN ('ALTER TABLE')
                EXECUTE FUNCTION public.reject_attach()
        """.trimIndent())
        assertEquals("23514", assertThrows(SQLException::class.java) {
            transaction { StorageWindows.provision(it, topic, 1) }
        }.sqlState)
        assertEquals(1, states().size)
        assertEquals(listOf(""), database.query("SELECT coalesce(to_regclass('jpgmq.topic_${topic.id}_w1')::text,'')"))
        assertEquals(0L, Publisher(source, topic).publish(PublishRecord(null, partition = 0)).offset)
        database.executeAsAdmin("DROP EVENT TRIGGER reject_attach")
        assertTrue(transaction { StorageWindows.provision(it, topic, 1) })
        assertTrue(transaction { StorageWindows.activate(it, topic, 1) })
        assertEquals(listOf("1", "0", "0", "0"), ends(0))
    }

    @Test
    fun `failed activation rolls back seal boundaries and pointer while leaving prepared window reusable`() {
        transaction { StorageWindows.provision(it, topic, 1) }
        database.execute("""
            CREATE FUNCTION public.reject_activation() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN IF NEW.state='active' THEN RAISE EXCEPTION 'activation rejected' USING ERRCODE='23514'; END IF; RETURN NEW; END $$;
            CREATE TRIGGER reject_activation AFTER UPDATE ON jpgmq.storage_windows
                FOR EACH ROW EXECUTE FUNCTION public.reject_activation()
        """.trimIndent())
        assertEquals("23514", assertThrows(SQLException::class.java) {
            transaction { StorageWindows.activate(it, topic, 1) }
        }.sqlState)
        assertEquals(0L, active())
        assertTrue(ends(0).isEmpty())
        assertEquals(listOf("0:active:true:true:true", "1:prepared:true:false:true"), states())
        Publisher(source, topic).publish(PublishRecord(null, partition = 1))
        database.execute("DROP TRIGGER reject_activation ON jpgmq.storage_windows")
        transaction { StorageWindows.activate(it, topic, 1) }
        assertEquals(listOf("0", "1", "0", "0"), ends(0))
    }

    @Test
    fun `backend loss before activation commit rolls back the entire transition and permits retry`() {
        transaction { StorageWindows.provision(it, topic, 1) }
        source.connection.use { connection ->
            connection.autoCommit = false
            val pid = scalar(connection, "SELECT pg_backend_pid()")
            assertTrue(StorageWindows.activate(connection, topic, 1))
            database.executeAsAdmin("SELECT pg_terminate_backend($pid)")
            assertThrows(SQLException::class.java) { connection.commit() }
        }
        assertEquals(0L, active())
        assertTrue(ends(0).isEmpty())
        assertEquals(listOf("0:active:true:true:true", "1:prepared:true:false:true"), states())
        assertTrue(transaction { StorageWindows.activate(it, topic, 1) })
        assertFalse(transaction { StorageWindows.activate(it, topic, 1) })
    }

    @Test
    fun `concurrent public consumption and multi partition publishing remain continuous through repeated rotations`() {
        Consumer(source, topic, GroupConfig("continuous", InitialOffset.EARLIEST)).use { consumer ->
            val start = CyclicBarrier(4)
            Executors.newFixedThreadPool(3).use { workers ->
                val publishers = List(2) { writer ->
                    workers.submit {
                        start.await(10, TimeUnit.SECONDS)
                        val publisher = Publisher(source, topic)
                        repeat(20) {
                            publisher.publish(List(32) { PublishRecord(byteArrayOf(writer.toByte()), partition = writer * 2 + it % 2) })
                        }
                    }
                }
                val reading = workers.submit<List<ConsumerRecord>> {
                    start.await(10, TimeUnit.SECONDS)
                    val records = ArrayList<ConsumerRecord>()
                    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
                    while (records.size < 1280 && System.nanoTime() < deadline) {
                        val batch = consumer.poll(maxRecords = 37)
                        records.addAll(batch.records)
                        consumer.commit(batch)
                    }
                    records
                }
                start.await(10, TimeUnit.SECONDS)
                for (window in 1L..8L) {
                    transaction { StorageWindows.provision(it, topic, window) }
                    transaction { StorageWindows.activate(it, topic, window) }
                }
                publishers.forEach { it.get(15, TimeUnit.SECONDS) }
                val records = reading.get(25, TimeUnit.SECONDS)
                assertEquals(1280, records.size)
                repeat(4) { partition ->
                    assertEquals((0L..319L).toList(), records.filter { it.partition == partition }.map { it.offset })
                }
                assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty())
            }
        }
    }

    @Test
    fun `backend loss during attach leaves no orphan table or metadata`() {
        source.connection.use { gate ->
            gate.autoCommit = false
            sql(gate, "LOCK TABLE ONLY jpgmq.topic_${topic.id} IN SHARE UPDATE EXCLUSIVE MODE")
            val gatePid = scalar(gate, "SELECT pg_backend_pid()")
            Executors.newSingleThreadExecutor().use { workers ->
                val future = workers.submit<Boolean> { transaction(named("lost-provision")) { StorageWindows.provision(it, topic, 1) } }
                try {
                    val pid = awaitBlocked("lost-provision", gatePid)
                    database.executeAsAdmin("SELECT pg_terminate_backend($pid)")
                    assertInstanceOf(SQLException::class.java, assertThrows(ExecutionException::class.java) { future.get(10, TimeUnit.SECONDS) }.cause)
                } finally { gate.rollback() }
            }
        }
        assertEquals(1, states().size)
        assertEquals(listOf(""), database.query("SELECT coalesce(to_regclass('jpgmq.topic_${topic.id}_w1')::text,'')"))
        assertTrue(transaction { StorageWindows.provision(it, topic, 1) })
    }

    @Test
    fun `prepared attach allows publishing and reads without an exclusive parent or topic gate`() {
        Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), partition = 0))
        source.connection.use { provision ->
            provision.autoCommit = false
            StorageWindows.provision(provision, topic, 1)
            val locks = query(provision, "SELECT mode FROM pg_locks WHERE pid=pg_backend_pid() AND relation='jpgmq.topic_${topic.id}'::regclass AND granted ORDER BY mode")
            assertTrue(locks.contains("ShareUpdateExclusiveLock"), locks.toString())
            assertFalse(locks.contains("AccessExclusiveLock"), locks.toString())
            Executors.newSingleThreadExecutor().use { workers ->
                assertEquals(1L, workers.submit<PublishedRecord> { Publisher(source, topic).publish(PublishRecord(null, partition = 0)) }.get(5, TimeUnit.SECONDS).offset)
                assertEquals(2, workers.submit<Int> { PartitionReader(source, topic).use { it.read(0, 0).records.size } }.get(5, TimeUnit.SECONDS))
            }
            provision.commit()
        }
        // Activation has no physical DDL: even a reader retaining AccessShareLock can continue.
        source.connection.use { reader ->
            reader.autoCommit = false
            sql(reader, "SELECT * FROM jpgmq.topic_${topic.id}")
            Executors.newSingleThreadExecutor().use { workers ->
                assertTrue(workers.submit<Boolean> { transaction { StorageWindows.activate(it, topic, 1) } }.get(5, TimeUnit.SECONDS))
            }
            reader.rollback()
        }
    }

    @Test
    fun `activation drains a whole multi chunk publication and blocks later producers until seal commits`() {
        blockedPublication(fail = false)
    }

    @Test
    fun `publisher failure cannot leak reserved offsets into seal boundaries`() {
        blockedPublication(fail = true)
    }

    private fun blockedPublication(fail: Boolean) {
        transaction { StorageWindows.provision(it, topic, 1) }
        val other = transaction { Jpgmq.createTopic(it, TopicConfig("unrelated", 2)) }
        database.execute("""
            CREATE FUNCTION public.append_gate() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.value=decode('ff','hex') THEN PERFORM pg_advisory_xact_lock(81808); END IF;
                IF NEW.value=decode('fe','hex') THEN RAISE EXCEPTION 'failed append' USING ERRCODE='23514'; END IF;
                RETURN NEW;
            END $$;
            CREATE TRIGGER append_gate BEFORE INSERT ON jpgmq.topic_${topic.id}
                FOR EACH ROW EXECUTE FUNCTION public.append_gate()
        """.trimIndent())
        source.connection.use { gate ->
            gate.autoCommit = false
            sql(gate, "SELECT pg_advisory_xact_lock(81808)")
            val gatePid = scalar(gate, "SELECT pg_backend_pid()")
            Executors.newFixedThreadPool(3).use { workers ->
                val inputs = List(2049) { index -> PublishRecord(byteArrayOf(when {
                    index == 0 -> -1
                    fail && index == 2048 -> -2
                    else -> 1
                }), partition = index % 4) }
                val earlier = workers.submit<List<PublishedRecord>> { Publisher(named("window-early"), topic).publish(inputs) }
                val activated = CountDownLatch(1)
                val finishRotation = CountDownLatch(1)
                try {
                    val earlierPid = awaitBlocked("window-early", gatePid)
                    val rotation = workers.submit<Boolean> {
                        transaction(named("window-rotation")) {
                            StorageWindows.activate(it, topic, 1).also {
                                activated.countDown()
                                check(finishRotation.await(15, TimeUnit.SECONDS))
                            }
                        }
                    }
                    val rotationPid = awaitBlocked("window-rotation", earlierPid)
                    assertEquals(listOf("0", "0", "0", "0"), heads())
                    PartitionReader(source, topic).use { assertTrue(it.read(0, 0).records.isEmpty()) }
                    assertEquals(0L, Publisher(source, other).publish(PublishRecord(null, partition = 0)).offset)
                    // LATEST must not skip the still-pending earlier publication during rotation.
                    Consumer(source, topic, GroupConfig("during", InitialOffset.LATEST)).use { consumer ->
                        assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty())
                        gate.commit()
                        if (fail) {
                            val error = assertThrows(ExecutionException::class.java) { earlier.get(15, TimeUnit.SECONDS) }.cause
                            assertEquals(PublicationOutcome.NOT_COMMITTED, (error as PublicationException).outcome)
                        } else assertEquals(2049, earlier.get(15, TimeUnit.SECONDS).size)
                        assertTrue(activated.await(10, TimeUnit.SECONDS))
                        val later = workers.submit<List<PublishedRecord>> { Publisher(named("window-later"), topic).publish(List(4) { PublishRecord(null, partition = it) }) }
                        awaitBlocked("window-later", rotationPid)
                        finishRotation.countDown()
                        assertTrue(rotation.get(15, TimeUnit.SECONDS))
                        later.get(15, TimeUnit.SECONDS)
                        assertEquals(if (fail) listOf("0", "0", "0", "0") else listOf("513", "512", "512", "512"), ends(0))
                        val visible = consumer.poll(maxRecords = 10_000, wait = Duration.ZERO)
                        assertEquals(if (fail) 4 else 2053, visible.records.size)
                        visible.records.groupBy { it.partition }.forEach { (_, records) ->
                            assertEquals((0L until records.size.toLong()).toList(), records.map { it.offset })
                        }
                        consumer.commit(visible)
                    }
                    assertEquals(listOf("4"), database.query("SELECT count(*) FROM jpgmq.topic_${topic.id} WHERE window_id=1"))
                    assertEquals(listOf(if (fail) "0" else "2049"), database.query("SELECT count(*) FROM jpgmq.topic_${topic.id} WHERE window_id=0"))
                } finally {
                    gate.rollback()
                    finishRotation.countDown()
                }
            }
        }
    }

    @Test
    fun `rotation waits on its own topic only and rollback unblocks a publisher into the old window`() {
        val other = transaction { Jpgmq.createTopic(it, TopicConfig("other", 1)) }
        transaction { StorageWindows.provision(it, topic, 1) }
        source.connection.use { rotation ->
            rotation.autoCommit = false
            StorageWindows.activate(rotation, topic, 1)
            val rotationPid = scalar(rotation, "SELECT pg_backend_pid()")
            Executors.newSingleThreadExecutor().use { workers ->
                val writer = workers.submit<PublishedRecord> { Publisher(named("rollback-writer"), topic).publish(PublishRecord(null, partition = 0)) }
                try {
                    awaitBlocked("rollback-writer", rotationPid)
                    transaction { StorageWindows.provision(it, other, 1) }
                    transaction { StorageWindows.activate(it, other, 1) }
                    Publisher(source, other).publish(PublishRecord(null, partition = 0))
                    assertEquals(0L, active())
                    rotation.rollback()
                    assertEquals(0L, writer.get(10, TimeUnit.SECONDS).offset)
                } finally { rotation.rollback() }
            }
        }
        assertEquals(listOf("0"), database.query("SELECT window_id FROM jpgmq.topic_${topic.id}"))
        assertTrue(ends(0).isEmpty())
    }

    @Test
    fun `bounded consumer commits and restart replay cross rotations with earliest latest and sparse offsets`() {
        val publisher = Publisher(source, topic)
        publisher.publish(List(12) { PublishRecord(byteArrayOf(it.toByte()), partition = it % 4) })
        val config = GroupConfig("replay", InitialOffset.EARLIEST)
        Consumer(source, topic, config).use { consumer ->
            val first = consumer.poll(maxRecords = 2, wait = Duration.ZERO)
            assertEquals(listOf(0L, 1L), first.records.map { it.offset })
            transaction { StorageWindows.provision(it, topic, 1) }
            transaction { StorageWindows.activate(it, topic, 1) }
            publisher.publish(List(8) { PublishRecord(byteArrayOf(9), partition = it % 4) })
            consumer.commit(first)
            val pending = consumer.poll(maxRecords = 2, wait = Duration.ZERO)
            assertEquals(1, pending.records.first().partition)
        }
        // Simulate a future removal without changing the replay floor or any offsets.
        database.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE partition_id=2 AND record_offset=1")
        transaction { StorageWindows.provision(it, topic, 2) }
        transaction { StorageWindows.activate(it, topic, 2) }
        publisher.publish(List(4) { PublishRecord(null, partition = it) })
        Consumer(source, topic, config).use { resumed ->
            val seen = mutableListOf<ConsumerRecord>()
            while (true) {
                val batch = resumed.poll(maxRecords = 3, maxBytes = 12, wait = Duration.ZERO)
                if (batch.records.isEmpty()) break
                assertTrue(batch.records.size <= 3)
                seen.addAll(batch.records)
                resumed.commit(batch)
            }
            assertEquals(21, seen.size)
            repeat(4) { partition ->
                val start = if (partition == 0) 2L else 0L
                assertEquals((start until 6L).filterNot { partition == 2 && it == 1L }, seen.filter { it.partition == partition }.map { it.offset })
            }
        }
        Consumer(source, topic, GroupConfig("new-earliest", InitialOffset.EARLIEST)).use { earliest ->
            assertEquals(23, earliest.poll(maxRecords = 100, wait = Duration.ZERO).records.size)
        }
        Consumer(source, topic, GroupConfig("new-latest")).use { latest ->
            assertTrue(latest.poll(wait = Duration.ZERO).records.isEmpty())
            transaction { StorageWindows.provision(it, topic, 3) }
            transaction { StorageWindows.activate(it, topic, 3) }
            publisher.publish(PublishRecord(null, partition = 3))
            val batch = latest.poll(wait = Duration.ZERO)
            assertEquals(6L, batch.records.single().offset)
            latest.commit(batch)
        }
    }

    @Test
    fun `upgrade from V5 preserves existing storage timestamps progress and payloads`() {
        TestDatabase().use { old ->
            val oldSource = old.dataSource()
            Flyway.configure().dataSource(oldSource).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("5").load().migrate()
            val legacy = transaction(oldSource) { Jpgmq.createTopic(it, TopicConfig("legacy", 1)) }
            Publisher(oldSource, legacy).publish(PublishRecord(byteArrayOf(7), partition = 0))
            // Seed V5 durable progress with V5 SQL; today's reader requires the replay-floor migration.
            transaction(oldSource) { connection ->
                val group = ConsumerGroups.create(connection, legacy, GroupConfig("legacy-group", InitialOffset.EARLIEST))
                connection.createStatement().use { it.execute("UPDATE jpgmq.group_assignments SET next_offset=1 WHERE group_id=${group.id}") }
            }
            val opened = old.query("SELECT opened_at::text FROM jpgmq.storage_windows").single()
            Jpgmq.initialize(oldSource)
            assertEquals(listOf(opened), old.query("SELECT activated_at::text FROM jpgmq.storage_windows"))
            transaction(oldSource) { StorageWindows.provision(it, legacy, 1) }
            transaction(oldSource) { StorageWindows.activate(it, legacy, 1) }
            Publisher(oldSource, legacy).publish(PublishRecord(byteArrayOf(8), partition = 0))
            Consumer(oldSource, legacy, GroupConfig("legacy-group", InitialOffset.EARLIEST)).use { resumed ->
                val record = resumed.poll(wait = Duration.ZERO).records.single()
                assertEquals(1L, record.offset)
                assertArrayEquals(byteArrayOf(8), record.value)
            }
        }
    }

    @Test
    fun `window bounds transaction isolation definitions and metadata constraints are enforced`() {
        source.connection.use { connection ->
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.provision(connection, topic, 1) }
            connection.autoCommit = false
            for (id in listOf(Long.MIN_VALUE, -1L, 0L, Long.MAX_VALUE)) {
                assertThrows(IllegalArgumentException::class.java) { StorageWindows.provision(connection, topic, id) }
                assertThrows(IllegalArgumentException::class.java) { StorageWindows.activate(connection, topic, id) }
            }
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.provision(connection, topic, 2) }
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.activate(connection, topic, 1) }
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.activate(connection, topic, 2) }
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.provision(connection, Topic(topic.id, TopicConfig("wrong", 4)), 1) }
            connection.rollback()
            connection.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.provision(connection, topic, 1) }
            connection.rollback()
            assertThrows(IllegalArgumentException::class.java) { StorageWindows.activate(connection, topic, 1) }
            connection.rollback()
        }
        for ((sql, state) in listOf(
            "INSERT INTO jpgmq.storage_windows(topic_id,window_id) VALUES (${topic.id},1)" to "23505",
            "UPDATE jpgmq.storage_windows SET state='sealed' WHERE topic_id=${topic.id}" to "23514",
            "UPDATE jpgmq.storage_windows SET state='unknown' WHERE topic_id=${topic.id}" to "23514",
            "INSERT INTO jpgmq.window_partition_ends VALUES (${topic.id},0,0,-1)" to "23514",
            "INSERT INTO jpgmq.window_partition_ends VALUES (${topic.id},1,0,0)" to "23503",
            "INSERT INTO jpgmq.window_partition_ends VALUES (${topic.id},0,4,0)" to "23503",
            "UPDATE jpgmq.storage_windows SET window_id=${Long.MAX_VALUE} WHERE topic_id=${topic.id}" to "23514",
        )) assertEquals(state, assertThrows(SQLException::class.java) { database.execute(sql) }.sqlState, sql)
    }

    @Test
    fun `last representable window upper bound does not overflow and exhausted targets are rejected`() {
        database.execute("""
            BEGIN;
            UPDATE jpgmq.storage_windows SET window_id=${Long.MAX_VALUE - 2} WHERE topic_id=${topic.id};
            UPDATE jpgmq.topics SET active_window=${Long.MAX_VALUE - 2} WHERE id=${topic.id};
            COMMIT
        """.trimIndent())
        assertTrue(transaction { StorageWindows.provision(it, topic, Long.MAX_VALUE - 1) })
        assertTrue(transaction { StorageWindows.activate(it, topic, Long.MAX_VALUE - 1) })
        assertEquals(Long.MAX_VALUE - 1, active())
        assertEquals(0L, Publisher(source, topic).publish(PublishRecord(null, partition = 0)).offset)
        assertFalse(transaction { StorageWindows.activate(it, topic, Long.MAX_VALUE - 1) })
        assertThrows(IllegalArgumentException::class.java) { transaction { StorageWindows.provision(it, topic, Long.MAX_VALUE) } }
    }

    @Test
    fun `new physical windows preserve compacted key constraints binary headers and tombstones`() {
        val compacted = transaction { Jpgmq.createTopic(it, TopicConfig("compacted", 2, compacted = true)) }
        val publisher = Publisher(source, compacted)
        val key = byteArrayOf(0, -1)
        val headers = listOf(Header("x", byteArrayOf(-128)), Header("x", byteArrayOf()))
        publisher.publish(PublishRecord(byteArrayOf(1), key, headers, partition = 1))
        transaction { StorageWindows.provision(it, compacted, 1) }
        transaction { StorageWindows.activate(it, compacted, 1) }
        publisher.publish(PublishRecord(null, key, headers, partition = 1))
        assertEquals("23502", assertThrows(SQLException::class.java) {
            database.execute("INSERT INTO jpgmq.topic_${compacted.id}(window_id,partition_id,record_offset) VALUES (1,1,2)")
        }.sqlState)
        assertThrows(IllegalArgumentException::class.java) { publisher.publish(PublishRecord(null, partition = 1)) }
        PartitionReader(source, compacted).use { reader ->
            val records = reader.read(1, 0).records
            assertEquals(listOf(0L, 1L), records.map { it.offset })
            records.forEach { assertArrayEquals(key, it.key); assertEquals(headers, it.headers) }
            assertArrayEquals(byteArrayOf(1), records.first().value)
            assertNull(records.last().value)
        }
    }

    @Test
    fun `multi window query plans use ordered indexes and prune payload fetches`() {
        val publisher = Publisher(source, topic)
        for (window in 0L..4L) {
            if (window > 0) {
                transaction { StorageWindows.provision(it, topic, window) }
                transaction { StorageWindows.activate(it, topic, window) }
            }
            publisher.publish(List(800) { PublishRecord(ByteArray(256), partition = it % 4) })
        }
        database.execute("ANALYZE jpgmq.topic_${topic.id}")
        source.connection.use { connection ->
            connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS, COSTS OFF) " + readSql(topic.id)).use { statement ->
                statement.setInt(1, 0)
                statement.setLong(2, 590)
                statement.setInt(3, 25)
                statement.setInt(4, 0)
                statement.setLong(5, 1024 * 1024)
                statement.setBoolean(6, true)
                val plan = statement.executeQuery().use { rows -> buildString { while (rows.next()) appendLine(rows.getString(1)) } }
                Files.createDirectories(Path.of("build/windows"))
                Files.writeString(Path.of("build/windows/read-plan.txt"), plan)
                assertTrue(plan.contains("Merge Append"), plan)
                assertTrue(plan.contains("Index Scan"), plan)
                assertFalse(plan.contains("Seq Scan"), plan)
                assertTrue(plan.contains("never executed"), plan)
            }
        }
        PartitionReader(source, topic).use { reader ->
            val result = reader.read(0, 590, ReadLimits(25))
            assertEquals((590L..614L).toList(), result.records.map { it.offset })
            assertEquals(615L, result.nextOffset)
        }
    }

    private fun states(): List<String> = database.query("""
        SELECT window_id || ':' || state || ':' || (opened_at IS NOT NULL) || ':' ||
            (activated_at IS NOT NULL) || ':' || (sealed_at IS NULL)
        FROM jpgmq.storage_windows WHERE topic_id=${topic.id} ORDER BY window_id
    """.trimIndent())

    private fun ends(window: Long) = database.query("SELECT next_offset FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id} AND window_id=$window ORDER BY partition_id")
    private fun heads() = database.query("SELECT next_offset FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} ORDER BY partition_id")
    private fun active(): Long = database.query("SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}").single().toLong()

    private fun <T> transaction(dataSource: DataSource = source, block: (Connection) -> T): T = dataSource.connection.use { connection ->
        connection.autoCommit = false
        try { block(connection).also { connection.commit() } }
        catch (error: Throwable) {
            try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            throw error
        }
    }

    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { sql(this, "SET application_name='$name'") }
    }

    private fun sql(connection: Connection, sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection, sql: String): List<String> = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> buildList { while (rows.next()) add(rows.getString(1)) } }
    }
    private fun scalar(connection: Connection, sql: String) = query(connection, sql).single().toInt()

    private fun awaitBlocked(name: String, blocker: Int): Int {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        source.connection.use { observer ->
            do {
                val result = query(observer, "SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))")
                if (result.isNotEmpty()) return result.single().toInt()
                Thread.yield()
            } while (System.nanoTime() < deadline)
        }
        fail<Unit>("$name did not block behind $blocker")
        error("unreachable")
    }
}
