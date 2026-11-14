package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

class WindowPruningIntegrationTest {
    private val database = TestDatabase()
    private val source = database.dataSource()

    init { Jpgmq.initialize(source) }

    @AfterEach
    fun close() = database.close()

    @Test
    fun `exclusive sealing ends prune independently through empty windows and sparse offsets`() {
        val topic = topic()
        publish(topic, 0, 3)
        rotate(topic, 1)
        publish(topic, 1, 1)
        rotate(topic, 2)
        publish(topic, 0, 2)
        rotate(topic, 3)
        PartitionReader(source, topic).use { reader ->
            transaction { c ->
                assertEquals(mapOf(0 to 0L), reader.validate(c, mapOf(0 to 2L)))
                assertEquals(mapOf(0 to 2L), reader.validate(c, mapOf(0 to 3L)))
                assertEquals(mapOf(0 to 3L, 1 to 3L), reader.validate(c, mapOf(1 to 1L, 0 to 5L)))
                assertEquals(mapOf(0 to 2L, 1 to 1L), reader.validate(c, mapOf(1 to 0L, 0 to 4L)))
                assertEquals(mapOf(0 to 3L), reader.validate(c, mapOf(0 to Long.MAX_VALUE)))
            }
            database.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE partition_id=0 AND record_offset IN(1,3)")
            assertEquals(listOf(2L, 4L), reader.read(0, 1).records.map { it.offset })
            val sparse = reader.read(0, 3, ReadLimits(1, 1))
            assertEquals(listOf(4L), sparse.records.map { it.offset })
            assertEquals(5L, sparse.nextOffset)
            assertTrue(reader.read(0, 5).records.isEmpty())
        }
    }

    @Test
    fun `missing sealing metadata weakens pruning instead of hiding history`() {
        val topic = topic()
        publish(topic, 0, 2); rotate(topic, 1); publish(topic, 0, 1)
        database.execute("DELETE FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id}")
        PartitionReader(source, topic).use { reader ->
            transaction { assertEquals(mapOf(0 to 0L), reader.validate(it, mapOf(0 to 2L))) }
            assertEquals(listOf(0L, 1L, 2L), reader.read(0, 0).records.map { it.offset })
        }
    }

    @Test
    fun `prepared and rolled back activations cannot advance a reader bound`() {
        val topic = topic()
        publish(topic, 0, 1)
        source.connection.use { provisioning ->
            provisioning.autoCommit = false
            StorageWindows.provision(provisioning, topic, 1)
            provisioning.rollback()
        }
        transaction { StorageWindows.provision(it, topic, 1) }
        source.connection.use { activating ->
            activating.autoCommit = false
            StorageWindows.activate(activating, topic, 1)
            PartitionReader(source, topic).use { reader ->
                transaction { assertEquals(mapOf(0 to 0L), reader.validate(it, mapOf(0 to 1L))) }
                assertEquals(0L, reader.read(0, 0).records.single().offset)
            }
            activating.rollback()
        }
        transaction { StorageWindows.activate(it, topic, 1) }
        publish(topic, 0, 1)
        PartitionReader(source, topic).use { reader ->
            transaction { assertEquals(mapOf(0 to 1L), reader.validate(it, mapOf(0 to 1L))) }
            assertEquals(1L, reader.read(0, 1).records.single().offset)
        }
    }

    @Test
    fun `rotation and publishing between bound observation and read remain visible`() {
        val topic = topic()
        publish(topic, 0, 1); rotate(topic, 1); publish(topic, 0, 1)
        PartitionReader(source, topic).use { reader ->
            transaction { c ->
                val windows = reader.validate(c, mapOf(0 to 1L))
                assertEquals(1L, windows.getValue(0))
                transaction { StorageWindows.provision(it, topic, 2) }
                assertEquals(listOf(1L), reader.readLocked(c, 0, 1, windows.getValue(0), ReadLimits(), true).records.map { it.offset })
                transaction { StorageWindows.activate(it, topic, 2) }
                publish(topic, 0, 1)
                rotate(topic, 3); publish(topic, 0, 1)
                val records = reader.readLocked(c, 0, 1, windows.getValue(0), ReadLimits(), true).records
                assertEquals(listOf(1L, 2L, 3L), records.map { it.offset })
            }
        }
    }

    @Test
    fun `a newer frontier never prunes old surviving base records or exposes unpublished changes`() {
        val topic = topic(compacted = true)
        keyed(topic, "ancient", "keep"); keyed(topic, "a", "old"); keyed(topic, "b", "old")
        rotate(topic, 1); age(topic); drain(topic)
        keyed(topic, "a", "new"); keyed(topic, "b", null); keyed(topic, "c", "new")
        rotate(topic, 2); age(topic)
        val job = checkNotNull(Compaction.prepare(source, topic))
        PartitionReader(source, topic).use { reader ->
            transaction { reading ->
                val windows = reader.validate(reading, mapOf(0 to 0L))
                assertEquals(1L, windows.getValue(0))
                source.connection.use { applying ->
                    applying.autoCommit = false
                    assertTrue(Compaction.publish(applying, topic, job))
                    assertEquals((0L..5L).toList(), reader.readLocked(reading, 0, 0, windows.getValue(0), ReadLimits(), true).records.map { it.offset })
                    applying.commit()
                }
                val result = reader.readLocked(reading, 0, 0, windows.getValue(0), ReadLimits(), true)
                assertEquals(listOf(0L, 3L, 4L, 5L), result.records.map { it.offset })
                assertEquals("keep", result.records.first().value!!.decodeToString())
                assertNull(result.records[2].value)
            }
            transaction { assertEquals(mapOf(0 to 2L), reader.validate(it, mapOf(0 to 0L))) }
            assertEquals(listOf(4L, 5L), reader.read(0, 4).records.map { it.offset })
        }
    }

    @Test
    fun `reclamation and historical metadata pruning preserve old base and new raw records`() {
        val topic = topic(compacted = true)
        keyed(topic, "ancient", "keep"); rotate(topic, 1); age(topic); drain(topic)
        keyed(topic, "recent", "keep"); rotate(topic, 2); age(topic); drain(topic)
        assertTrue(Retention.reclaim(source, topic))
        assertTrue(transaction { WindowMetadata.prune(it, topic) } > 0)
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.window_partition_ends WHERE topic_id=${topic.id} AND window_id=0"))
        keyed(topic, "active", "keep")
        PartitionReader(source, topic).use { reader ->
            transaction { assertEquals(mapOf(0 to 2L), reader.validate(it, mapOf(0 to 0L))) }
            assertEquals(listOf(0L, 1L, 2L), reader.read(0, 0).records.map { it.offset })
        }
    }

    @Test
    fun `a pending detach cannot hide compacted survivors from a newly bounded read`() {
        val topic = topic(compacted = true)
        keyed(topic, "a", "old"); keyed(topic, "a", "new"); keyed(topic, "deleted", null)
        rotate(topic, 1); age(topic); drain(topic)
        keyed(topic, "recent", "keep")
        val reclaimer = object : DataSource by source {
            override fun getConnection(): Connection = source.connection.apply { setClientInfo("ApplicationName", "pruned-detach") }
        }
        source.connection.use { blocker ->
            blocker.autoCommit = false
            blocker.createStatement().use { it.execute("LOCK TABLE jpgmq.topic_${topic.id}_w0 IN ACCESS SHARE MODE") }
            Executors.newSingleThreadExecutor().use { worker ->
                val cleanup = worker.submit<Boolean> { Retention.reclaim(reclaimer, topic) }
                try {
                    val until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
                    while (database.query("SELECT inhdetachpending::text FROM pg_inherits WHERE inhrelid='jpgmq.topic_${topic.id}_w0'::regclass").single() != "true") {
                        check(System.nanoTime() < until) { "Expected pending detach." }
                        Thread.yield()
                    }
                    PartitionReader(source, topic).use { reader ->
                        transaction { assertEquals(mapOf(0 to 1L), reader.validate(it, mapOf(0 to 0L))) }
                        val result = reader.read(0, 0)
                        assertEquals(listOf(1L, 2L, 3L), result.records.map { it.offset })
                        assertNull(result.records[1].value)
                    }
                    blocker.commit()
                    assertTrue(cleanup.get(10, TimeUnit.SECONDS))
                } finally { blocker.rollback() }
            }
        }
    }

    @Test
    fun `bootstrap below deletion validity still includes ancient base after source removal`() {
        val topic = topic(compacted = true)
        keyed(topic, "ancient", "keep"); keyed(topic, "gone", null)
        rotate(topic, 1); age(topic); drain(topic)
        database.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()-interval '1 second' WHERE value IS NULL")
        assertEquals(1, TombstoneExpiration.expire(source, topic, 0))
        assertTrue(Retention.reclaim(source, topic))
        keyed(topic, "recent", "keep")
        PartitionReader(source, topic).use { reader -> assertThrows(DeletionHistoryGapException::class.java) { reader.read(0, 0) } }
        val group = GroupConfig("rebuild", InitialOffset.EARLIEST)
        Consumer.bootstrap(source, topic, group).use { consumer ->
            val first = consumer.poll(maxRecords = 1)
            assertEquals(0L, first.records.single().offset)
            consumer.commit(first)
            val second = consumer.poll(maxRecords = 1)
            assertEquals(2L, second.records.single().offset)
            consumer.commit(second)
            // The empty logical partition also requires its completion proof.
            repeat(2) { consumer.commit(consumer.poll(wait = Duration.ZERO)) }
            assertTrue(consumer.bootstrapProgress().values.all { it.complete })
        }
        Consumer(source, topic, group).use { consumer -> assertTrue(consumer.poll(wait = Duration.ZERO).records.isEmpty()) }
    }

    @Test
    fun `floor publication waits for the bounded read and then rejects the old cursor`() {
        val topic = topic()
        publish(topic, 0, 2); rotate(topic, 1); age(topic)
        PartitionReader(source, topic).use { reader ->
            source.connection.use { reading ->
                reading.autoCommit = false
                val windows = reader.validate(reading, mapOf(0 to 0L))
                val pid = scalar(reading, "SELECT pg_backend_pid()")
                Executors.newSingleThreadExecutor().use { worker ->
                    val floor = worker.submit<Long?> { transaction { c ->
                        c.createStatement().use { it.execute("SET LOCAL application_name='pruned-floor'") }
                        Retention.publishFloor(c, topic)
                    } }
                    try {
                        awaitBlocked("pruned-floor", pid)
                        assertEquals(listOf(0L, 1L), reader.readLocked(reading, 0, 0, windows.getValue(0), ReadLimits(), true).records.map { it.offset })
                        reading.commit()
                        assertEquals(0L, floor.get(10, TimeUnit.SECONDS))
                    } finally { reading.rollback() }
                }
            }
            assertThrows(RetentionGapException::class.java) { reader.read(0, 0) }
        }
    }

    @Test
    fun `custom and generic plans prune both raw references with constant parameter count`() {
        for (compacted in listOf(false, true)) {
            val topic = topic(compacted, if (compacted) "compacted-plan" else "plain-plan")
            for (window in 0L..15) {
                if (window > 0) rotate(topic, window)
                Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), byteArrayOf(1), partition = 0))
            }
            source.connection.use { c ->
                var parameter = 0
                val sql = readSql(topic.id, compacted).replace(Regex("\\?")) { "${'$'}${++parameter}" }
                assertEquals(if (compacted) 7 else 8, parameter)
                c.createStatement().use { s ->
                    s.execute("PREPARE pruned AS $sql")
                    val arguments = if (compacted) "0,15,8,0,1048576,true,15" else "0,15,15,8,0,15,1048576,true"
                    for (mode in listOf("force_custom_plan", "force_generic_plan")) {
                        s.execute("SET plan_cache_mode=$mode")
                        val plan = s.executeQuery("EXPLAIN(ANALYZE,BUFFERS,COSTS OFF) EXECUTE pruned($arguments)").use { r -> buildString { while (r.next()) appendLine(r.getString(1)) } }
                        assertFalse(plan.contains("${topic.id}_w0"), plan)
                        val scans = plan.lineSequence().filter { it.contains("Scan") && it.contains("on topic_${topic.id}_w") && !it.contains("never executed") }.toList()
                        assertEquals(2, scans.size, plan)
                        if (mode == "force_generic_plan") assertTrue(plan.contains("Subplans Removed: 15"), plan)
                    }
                    s.execute("DEALLOCATE pruned")
                }
            }
        }
    }

    private fun topic(compacted: Boolean = false, name: String = "pruning") = transaction {
        Jpgmq.createTopic(it, TopicConfig(name, 2, compacted, retention = if (compacted) null else Duration.ofMillis(1), compactionLag = if (compacted) Duration.ofMillis(1) else Duration.ZERO, tombstoneRetention = if (compacted) Duration.ofMillis(1) else null))
    }
    private fun publish(topic: Topic, partition: Int, count: Int) = Publisher(source, topic).publish(List(count) { PublishRecord(byteArrayOf(1), partition = partition) })
    private fun keyed(topic: Topic, key: String, value: String?) = Publisher(source, topic).publish(PublishRecord(value?.toByteArray(), key.toByteArray(), partition = 0))
    private fun rotate(topic: Topic, window: Long) {
        transaction { StorageWindows.provision(it, topic, window) }
        transaction { StorageWindows.activate(it, topic, window) }
    }
    private fun age(topic: Topic) = database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE topic_id=${topic.id} AND state='sealed'")
    private fun drain(topic: Topic) { var jobs = 0; while (Compaction.compact(source, topic) != null) check(++jobs < 20) }
    private fun scalar(connection: Connection, sql: String) = connection.createStatement().use { s -> s.executeQuery(sql).use { r -> r.next(); r.getInt(1) } }
    private fun awaitBlocked(name: String, blocker: Int) {
        val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (System.nanoTime() < end) {
            if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single() != "0") return
            Thread.yield()
        }
        fail<Unit>("Expected blocked backend $name")
    }
    private fun <T> transaction(action: (Connection) -> T): T = source.connection.use { c ->
        c.autoCommit = false
        try { action(c).also { c.commit() } } catch (error: Throwable) { runCatching { c.rollback() }; throw error }
    }
}
