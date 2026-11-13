package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLException
import java.time.Duration
import java.time.Instant
import java.util.concurrent.CancellationException
import java.util.concurrent.CountDownLatch
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource

class ReadingIntegrationTest {
    @Test
    fun `sequential reads preserve binary contents timestamps and inclusive cursors`() = database { db, source, topic ->
        val before = Instant.now().minusSeconds(1)
        val headers = listOf(Header("x\u0000", byteArrayOf(0, -1)), Header("x\u0000", byteArrayOf()))
        val inputs = listOf(
            PublishRecord(byteArrayOf(-1, 0, 127), byteArrayOf(0, -128), headers, 0),
            PublishRecord(null, byteArrayOf(), partition = 0),
            PublishRecord(byteArrayOf(), partition = 0),
        )
        Publisher(source, topic).publish(inputs)
        PartitionReader(source, topic).use { reader ->
            val batch = reader.read(0, 0)
            assertEquals(listOf(0L, 1L, 2L), batch.records.map { it.offset })
            assertEquals(3L, batch.nextOffset)
            batch.records.zip(inputs).forEach { (record, input) ->
                assertEquals(topic.id, record.topicId)
                assertEquals(0, record.partition)
                assertArrayEquals(input.key, record.key)
                assertArrayEquals(input.value, record.value)
                assertEquals(input.headers, record.headers)
                assertTrue(record.appendedAt >= before && record.appendedAt <= Instant.now().plusSeconds(1))
            }
            assertEquals(listOf(1L, 2L), reader.read(0, 1).records.map { it.offset })
            batch.records.first().value!![0] = 42
            batch.records.first().headers.first().value[0] = 42
            val again = reader.read(0, 0, ReadLimits(1))
            assertArrayEquals(inputs.first().value, again.records.single().value)
            assertEquals(headers, again.records.single().headers)
        }
        assertEquals(listOf("3"), db.query("SELECT next_offset FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} AND partition_id=0"))
    }

    @Test
    fun `empty partitions and offsets beyond the end retain their cursor`() = database { _, source, topic ->
        PartitionReader(source, topic).use { reader ->
            listOf(0L, 123L, Long.MAX_VALUE).forEach { offset ->
                val batch = reader.read(1, offset)
                assertTrue(batch.records.isEmpty())
                assertEquals(offset, batch.nextOffset)
                assertEquals(0L, batch.bytes)
            }
            Publisher(source, topic).publish(PublishRecord(byteArrayOf(), partition = 0))
            assertEquals(123L, reader.read(0, 123).nextOffset)
        }
    }

    @Test
    fun `last allocatable offset advances to the exclusive Long boundary`() = database { db, source, topic ->
        db.execute("INSERT INTO jpgmq.topic_${topic.id}(window_id,partition_id,record_offset) VALUES (0,0,${Long.MAX_VALUE - 1})")
        PartitionReader(source, topic).use { reader ->
            val batch = reader.read(0, Long.MAX_VALUE - 1)
            assertEquals(Long.MAX_VALUE - 1, batch.records.single().offset)
            assertEquals(Long.MAX_VALUE, batch.nextOffset)
            assertTrue(reader.read(0, batch.nextOffset).records.isEmpty())
        }
    }

    @Test
    fun `record and byte budgets return a prefix with oversized first record progress`() = database { _, source, topic ->
        Publisher(source, topic).publish(List(5) { PublishRecord(ByteArray(10), byteArrayOf(1), partition = 0) })
        PartitionReader(source, topic).use { reader ->
            assertEquals(2, reader.read(0, 0, ReadLimits(2, 1000)).records.size)
            val exact = reader.read(0, 0, ReadLimits(5, 32)) // key 1 + value 10 + encoded empty headers 5
            assertEquals(listOf(0L, 1L), exact.records.map { it.offset })
            assertEquals(32L, exact.bytes)
            assertEquals(2L, exact.nextOffset)
            val small = reader.read(0, 2, ReadLimits(5, 31))
            assertEquals(listOf(2L), small.records.map { it.offset })
            val oversized = reader.read(0, 3, ReadLimits(5, 1))
            assertEquals(listOf(3L), oversized.records.map { it.offset })
            assertEquals(16L, oversized.bytes)
            assertEquals(4L, oversized.nextOffset)
            assertEquals(listOf(4L), reader.read(0, oversized.nextOffset).records.map { it.offset })
            val deferred = reader.read(0, 3, ReadLimits(5, 1), allowOversized = false)
            assertTrue(deferred.records.isEmpty())
            assertEquals(3L, deferred.nextOffset)
            assertEquals(0L, deferred.bytes)
        }
    }

    @Test
    fun `sparse offsets across physical windows advance by last offset not count`() = database { db, source, topic ->
        val publisher = Publisher(source, topic)
        publisher.publish(List(3) { PublishRecord(byteArrayOf(1), partition = 0) })
        nextWindow(db, topic)
        publisher.publish(List(3) { PublishRecord(byteArrayOf(2), partition = 0) })
        db.execute("DELETE FROM jpgmq.topic_${topic.id} WHERE record_offset IN (1,3,4)")
        PartitionReader(source, topic).use { reader ->
            val first = reader.read(0, 0, ReadLimits(2))
            assertEquals(listOf(0L, 2L), first.records.map { it.offset })
            assertEquals(3L, first.nextOffset)
            val second = reader.read(0, first.nextOffset)
            assertEquals(listOf(5L), second.records.map { it.offset })
            assertEquals(6L, second.nextOffset)
            assertEquals(listOf(2L, 5L), reader.read(0, 1).records.map { it.offset })
            assertEquals(listOf<StoredRecord>(), reader.read(0, second.nextOffset).records)
        }
    }

    @Test
    fun `polls bound total results and rotate partitions without starving oversized records`() = database { _, source, topic ->
        val publisher = Publisher(source, topic)
        publisher.publish(List(4) { PublishRecord(ByteArray(5), partition = 0) } +
            List(2) { PublishRecord(ByteArray(1000), partition = 1) })
        PartitionPoller(source, topic, mapOf(0 to 0L, 1 to 0L)).use { poller ->
            val first = poller.poll(ReadLimits(10, 15))
            assertEquals(listOf(0), first.records.map { it.partition })
            assertEquals(mapOf(0 to 1L, 1 to 0L), first.nextOffsets)
            val second = poller.poll(ReadLimits(10, 15))
            assertEquals(listOf(1), second.records.map { it.partition })
            assertEquals(1005L, second.bytes)
            assertEquals(mapOf(0 to 1L, 1 to 1L), second.nextOffsets)
            assertEquals(0, poller.poll(ReadLimits(1)).records.single().partition)
            assertEquals(1, poller.poll(ReadLimits(1)).records.single().partition)
        }
    }

    @Test
    fun `a failed multi-partition poll does not advance any cursors`() = database { db, source, topic ->
        Publisher(source, topic).publish(listOf(PublishRecord(byteArrayOf(1), partition = 0), PublishRecord(null, partition = 1)))
        db.execute("UPDATE jpgmq.topic_${topic.id} SET headers=decode('0100000001','hex') WHERE partition_id=1")
        PartitionPoller(source, topic, mapOf(0 to 0L, 1 to 0L)).use { poller ->
            assertEquals("22000", assertThrows(SQLException::class.java) { poller.poll() }.sqlState)
            db.execute("UPDATE jpgmq.topic_${topic.id} SET headers=decode('0100000000','hex') WHERE partition_id=1")
            val batch = poller.poll()
            assertEquals(setOf(0, 1), batch.records.map { it.partition }.toSet())
            assertTrue(batch.records.all { it.offset == 0L })
            assertEquals(mapOf(0 to 1L, 1 to 1L), batch.nextOffsets)
        }
    }

    @Test
    fun `empty statement snapshot never skips a publication committed before result consumption`() = database { _, source, topic ->
        val once = AtomicBoolean()
        val hooked = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                val result = invoke(target, method, args)
                if (method.name == "prepareStatement" && (args?.firstOrNull() as? String)?.contains("WITH candidates") == true) {
                    proxy(result as PreparedStatement) { statement, operation, parameters ->
                        val rows = invoke(statement, operation, parameters)
                        if (operation.name == "executeQuery" && once.compareAndSet(false, true)) {
                            Publisher(source, topic).publish(PublishRecord(byteArrayOf(7), partition = 0))
                        }
                        rows
                    }
                } else result
            }
        }
        PartitionReader(hooked, topic).use { reader ->
            val empty = reader.read(0, 0)
            assertTrue(empty.records.isEmpty())
            assertEquals(0L, empty.nextOffset)
            assertEquals(0L, reader.read(0, empty.nextOffset).records.single().offset)
        }
    }

    @Test
    fun `fresh auto-commit snapshots also work with repeatable-read connection defaults`() = database { _, source, topic ->
        val repeatable = object : DataSource by source {
            override fun getConnection(): Connection = source.connection.apply {
                transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            }
        }
        PartitionReader(repeatable, topic).use { reader ->
            assertTrue(reader.read(0, 0).records.isEmpty())
            Publisher(source, topic).publish(PublishRecord(null, partition = 0))
            assertEquals(0L, reader.read(0, 0).records.single().offset)
        }
    }

    @Test
    fun `pending lower publication blocks higher visibility while other partitions progress`() = database { db, source, topic ->
        db.execute("""
            CREATE FUNCTION jpgmq.read_test_gate() RETURNS trigger LANGUAGE plpgsql AS ${'$'}${'$'}
            BEGIN
                IF NEW.value = convert_to('blocked', 'UTF8') THEN PERFORM pg_advisory_xact_lock(41004); END IF;
                RETURN NEW;
            END ${'$'}${'$'};
            CREATE TRIGGER read_test_gate BEFORE INSERT ON jpgmq.topic_${topic.id}
                FOR EACH ROW EXECUTE FUNCTION jpgmq.read_test_gate()
        """.trimIndent())
        source.connection.use { gate ->
            gate.autoCommit = false
            val gatePid = scalar(gate, "SELECT pg_backend_pid()")
            gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(41004)") }
            Executors.newFixedThreadPool(2).use { workers ->
                val early = workers.submit<PublishedRecord> {
                    Publisher(named(source, "read-early"), topic).publish(PublishRecord("blocked".toByteArray(), partition = 0))
                }
                source.connection.use { observer ->
                    awaitBlocked(observer, "read-early", gatePid)
                    val earlyPid = scalar(observer, "SELECT pid FROM pg_stat_activity WHERE application_name='read-early'")
                    val later = workers.submit<PublishedRecord> {
                        Publisher(named(source, "read-later"), topic).publish(PublishRecord(byteArrayOf(9), partition = 0))
                    }
                    try {
                        awaitBlocked(observer, "read-later", earlyPid)
                        PartitionPoller(source, topic, mapOf(0 to 0L, 1 to 0L)).use { poller ->
                            assertTrue(poller.poll().records.isEmpty())
                            Publisher(source, topic).publish(PublishRecord(null, partition = 1))
                            val independent = poller.poll()
                            assertEquals(listOf(1), independent.records.map { it.partition })
                            assertEquals(0L, independent.nextOffsets.getValue(0))
                            gate.commit()
                            assertEquals(0L, early.get(10, TimeUnit.SECONDS).offset)
                            assertEquals(1L, later.get(10, TimeUnit.SECONDS).offset)
                            val visible = poller.poll()
                            assertEquals(listOf(0L, 1L), visible.records.map { it.offset })
                            assertEquals(2L, visible.nextOffsets.getValue(0))
                        }
                    } finally {
                        gate.rollback()
                    }
                }
            }
        }
    }

    @Test
    fun `concurrent publishing and bounded polling deliver every offset once`() = database { _, source, topic ->
        val ready = CountDownLatch(2)
        val go = CountDownLatch(1)
        Executors.newFixedThreadPool(2).use { workers ->
            val writers = (0..1).map { partition -> workers.submit {
                ready.countDown()
                assertTrue(go.await(10, TimeUnit.SECONDS))
                val publisher = Publisher(source, topic)
                repeat(20) { publisher.publish(List(5) { PublishRecord(byteArrayOf(partition.toByte()), partition = partition) }) }
            } }
            assertTrue(ready.await(10, TimeUnit.SECONDS))
            go.countDown()
            PartitionPoller(source, topic, mapOf(0 to 0L, 1 to 0L)).use { poller ->
                val seen = ArrayList<StoredRecord>()
                val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(20)
                while (seen.size < 200 && System.nanoTime() < deadline) {
                    seen.addAll(poller.poll(ReadLimits(7, 100), Duration.ofMillis(200)).records)
                }
                assertEquals(200, seen.size)
                (0..1).forEach { partition ->
                    assertEquals((0L..99L).toList(), seen.filter { it.partition == partition }.map { it.offset })
                }
                assertTrue(poller.poll().records.isEmpty())
            }
            writers.forEach { it.get(10, TimeUnit.SECONDS) }
        }
    }

    @Test
    fun `bounded wait returns empty with unchanged cursors and released connections`() = database { _, source, topic ->
        val released = CountDownLatch(1)
        val observing = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                invoke(target, method, args).also { if (method.name == "close") released.countDown() }
            }
        }
        PartitionPoller(observing, topic, mapOf(0 to 10L)).use { poller ->
            Executors.newSingleThreadExecutor().use { workers ->
                val result = workers.submit<PollBatch> { poller.poll(wait = Duration.ofMillis(150)) }
                assertTrue(released.await(5, TimeUnit.SECONDS))
                val batch = result.get(5, TimeUnit.SECONDS)
                source.assertReleased()
                assertTrue(batch.records.isEmpty())
                assertEquals(mapOf(0 to 10L), batch.nextOffsets)
            }
        }
    }

    @Test
    fun `close wakes an idle poll without retaining a connection`() = database { _, source, topic ->
        val borrowed = CountDownLatch(1)
        val observing = object : DataSource by source {
            override fun getConnection(): Connection = source.connection.also { borrowed.countDown() }
        }
        val poller = PartitionPoller(observing, topic, mapOf(0 to 0L))
        Executors.newSingleThreadExecutor().use { workers ->
            val result = workers.submit<PollBatch> { poller.poll(wait = Duration.ofSeconds(30)) }
            assertTrue(borrowed.await(5, TimeUnit.SECONDS))
            poller.close()
            assertInstanceOf(CancellationException::class.java, assertThrows(ExecutionException::class.java) {
                result.get(5, TimeUnit.SECONDS)
            }.cause)
            source.assertReleased()
            assertThrows(CancellationException::class.java) { poller.poll() }
        }
    }

    @Test
    fun `waiting poll sees a later publication from a fresh statement snapshot`() = database { _, source, topic ->
        val emptyRead = CountDownLatch(1)
        val observing = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                invoke(target, method, args).also { if (method.name == "close") emptyRead.countDown() }
            }
        }
        PartitionPoller(observing, topic, mapOf(0 to 0L)).use { poller ->
            Executors.newSingleThreadExecutor().use { workers ->
                val result = workers.submit<PollBatch> { poller.poll(wait = Duration.ofSeconds(5)) }
                assertTrue(emptyRead.await(5, TimeUnit.SECONDS))
                Publisher(source, topic).publish(PublishRecord(byteArrayOf(3), partition = 0))
                val batch = result.get(5, TimeUnit.SECONDS)
                assertEquals(0L, batch.records.single().offset)
                assertEquals(mapOf(0 to 1L), batch.nextOffsets)
            }
        }
    }

    @Test
    fun `thread interruption cancels a waiting poll`() = database { _, source, topic ->
        val thread = AtomicReference<Thread>()
        val released = CountDownLatch(1)
        val observing = object : DataSource by source {
            override fun getConnection(): Connection = proxy(source.connection) { target, method, args ->
                invoke(target, method, args).also { if (method.name == "close") released.countDown() }
            }
        }
        PartitionPoller(observing, topic, mapOf(0 to 0L)).use { poller ->
            Executors.newSingleThreadExecutor().use { workers ->
                val result = workers.submit<PollBatch> {
                    thread.set(Thread.currentThread())
                    poller.poll(wait = Duration.ofSeconds(30))
                }
                assertTrue(released.await(5, TimeUnit.SECONDS))
                thread.get().interrupt()
                assertInstanceOf(InterruptedException::class.java, assertThrows(ExecutionException::class.java) {
                    result.get(5, TimeUnit.SECONDS)
                }.cause)
            }
        }
    }

    @Test
    fun `close cancels a blocked database query and releases its connection`() = database { _, source, topic ->
        source.connection.use { gate ->
            gate.autoCommit = false
            val pid = scalar(gate, "SELECT pg_backend_pid()")
            gate.createStatement().use { it.execute("LOCK TABLE jpgmq.topic_${topic.id} IN ACCESS EXCLUSIVE MODE") }
            val poller = PartitionPoller(named(source, "read-cancel"), topic, mapOf(0 to 0L))
            Executors.newSingleThreadExecutor().use { workers ->
                val result = workers.submit<PollBatch> { poller.poll() }
                try {
                    source.connection.use { awaitBlocked(it, "read-cancel", pid) }
                    poller.close()
                    assertInstanceOf(CancellationException::class.java, assertThrows(ExecutionException::class.java) {
                        result.get(5, TimeUnit.SECONDS)
                    }.cause)
                } finally {
                    gate.rollback()
                    poller.close()
                }
            }
        }
        source.assertReleased()
    }

    @Test
    fun `invalid inputs fail before borrowing and caller transactions are rejected`() = database { _, source, topic ->
        val count = AtomicInteger()
        val counting = object : DataSource by source {
            override fun getConnection(): Connection = source.connection.also { count.incrementAndGet() }
        }
        PartitionReader(counting, topic).use { reader ->
            assertThrows(IllegalArgumentException::class.java) { reader.read(-1, 0) }
            assertThrows(IllegalArgumentException::class.java) { reader.read(2, 0) }
            assertThrows(IllegalArgumentException::class.java) { reader.read(0, -1) }
            assertThrows(IllegalArgumentException::class.java) { ReadLimits(0) }
            assertThrows(IllegalArgumentException::class.java) { ReadLimits(10_001) }
            assertThrows(IllegalArgumentException::class.java) { ReadLimits(maxBytes = 0) }
            assertThrows(IllegalArgumentException::class.java) { ReadLimits(maxBytes = Long.MAX_VALUE) }
            assertThrows(IllegalArgumentException::class.java) { PartitionPoller(counting, topic, emptyMap()) }
            assertThrows(IllegalArgumentException::class.java) { PartitionPoller(counting, topic, mapOf(2 to 0L)) }
            PartitionPoller(counting, topic, mapOf(0 to 0L)).use { poller ->
                assertThrows(IllegalArgumentException::class.java) { poller.poll(wait = Duration.ofMillis(-1)) }
            }
            assertEquals(0, count.get())
        }
        val transactional = object : DataSource by source {
            override fun getConnection(): Connection = source.connection.apply { autoCommit = false }
        }
        PartitionReader(transactional, topic).use { reader ->
            assertThrows(IllegalArgumentException::class.java) { reader.read(0, 0) }
        }
    }

    @Test
    fun `bounded scans use partition offset indexes across windows`() = database { db, source, topic ->
        db.execute("""
            INSERT INTO jpgmq.topic_${topic.id}(window_id,partition_id,record_offset,value)
            SELECT 0,p,o,decode(repeat('ab',256),'hex') FROM generate_series(0,1) p CROSS JOIN generate_series(0,4999) o;
            UPDATE jpgmq.partition_offsets SET next_offset=5000 WHERE topic_id=${topic.id}
        """.trimIndent())
        nextWindow(db, topic)
        db.execute("""
            INSERT INTO jpgmq.topic_${topic.id}(window_id,partition_id,record_offset,value)
            SELECT 1,p,o,decode(repeat('cd',256),'hex') FROM generate_series(0,1) p CROSS JOIN generate_series(5000,9999) o;
            UPDATE jpgmq.partition_offsets SET next_offset=10000 WHERE topic_id=${topic.id};
            ANALYZE jpgmq.topic_${topic.id}
        """.trimIndent())
        source.connection.use { connection ->
            connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS, FORMAT TEXT) " + readSql(topic.id)).use { statement ->
                statement.setInt(1, 0)
                statement.setLong(2, 4950)
                statement.setLong(3, 0)
                statement.setInt(4, 100)
                statement.setInt(5, 0)
                statement.setLong(6, 0)
                statement.setLong(7, 1024 * 1024)
                statement.setBoolean(8, true)
                val plan = statement.executeQuery().use { rows -> buildList { while (rows.next()) add(rows.getString(1)) }.joinToString("\n") }
                java.nio.file.Files.createDirectories(java.nio.file.Path.of("build/reading"))
                java.nio.file.Files.writeString(java.nio.file.Path.of("build/reading/window-plan.txt"), plan)
                assertTrue(plan.contains("Index Scan"), plan)
                assertFalse(plan.contains("Seq Scan"), plan)
                assertTrue(plan.contains("Merge Append"), plan)
            }
        }
        PartitionReader(source, topic).use { reader ->
            assertEquals((4950L..5049L).toList(), reader.read(0, 4950, ReadLimits(100)).records.map { it.offset })
        }
    }

    private fun database(test: (TestDatabase, BorrowedDataSource, Topic) -> Unit) {
        TestDatabase().use { db ->
            val source = db.dataSource()
            Jpgmq.initialize(source)
            val topic = source.connection.use { connection ->
                connection.autoCommit = false
                Jpgmq.createTopic(connection, TopicConfig("reads", 2)).also { connection.commit() }
            }
            test(db, source, topic)
        }
    }

    private fun nextWindow(db: TestDatabase, topic: Topic) {
        db.dataSource().connection.use { connection ->
            connection.autoCommit = false
            StorageWindows.provision(connection, topic, 1)
            connection.commit()
            StorageWindows.activate(connection, topic, 1)
            connection.commit()
        }
    }

    private fun named(source: DataSource, name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply {
            createStatement().use { it.execute("SET application_name='$name'") }
        }
    }

    private fun scalar(connection: Connection, sql: String): Int = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> assertTrue(rows.next()); rows.getInt(1) }
    }

    private fun awaitBlocked(observer: Connection, name: String, blocker: Int) {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < deadline) {
            if (scalar(observer, "SELECT count(*) FROM pg_stat_activity WHERE application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))") > 0) return
        }
        fail<Unit>("$name never blocked on backend $blocker")
    }

    private inline fun <reified T> proxy(target: T, crossinline handler: (T, java.lang.reflect.Method, Array<out Any?>?) -> Any?): T =
        Proxy.newProxyInstance(T::class.java.classLoader, arrayOf(T::class.java)) { _, method, args -> handler(target, method, args) } as T

    private fun invoke(target: Any, method: java.lang.reflect.Method, args: Array<out Any?>?): Any? = try {
        method.invoke(target, *(args ?: emptyArray()))
    } catch (failure: InvocationTargetException) {
        throw failure.cause!!
    }
}
