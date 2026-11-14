package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.io.ByteArrayInputStream
import java.io.DataInputStream
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.Connection
import java.sql.SQLException
import java.time.Instant
import java.time.OffsetDateTime
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

class PublishingIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val executor = Executors.newFixedThreadPool(8)
    private val table: String get() = "jpgmq.topic_${topic.id}"

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = createTopic(TopicConfig("records", 4))
    }

    @AfterEach
    fun cleanup() {
        try {
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(15, TimeUnit.SECONDS))
        } finally {
            if (::database.isInitialized) database.close()
        }
    }

    @Test
    fun `per topic logs are durable range partitioned tables with one initial physical window`() {
        assertEquals(listOf("p:r"), database.query(
            "SELECT c.relpersistence::text || ':' || p.partstrat::text FROM pg_class c JOIN pg_partitioned_table p ON p.partrelid=c.oid WHERE c.oid='$table'::regclass",
        ))
        assertEquals(listOf("1"), database.query("SELECT count(*) FROM pg_inherits WHERE inhparent='$table'::regclass"))
        assertEquals(listOf("0"), database.query("SELECT window_id FROM jpgmq.storage_windows WHERE topic_id=${topic.id}"))
        assertEquals(listOf("4"), database.query("SELECT count(*) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}"))
    }

    @Test
    fun `rolling back topic creation removes its physical log and window`() {
        val rolledBack = source.connection.use { connection ->
            connection.autoCommit = false
            Jpgmq.createTopic(connection, TopicConfig("temporary", 2)).also { connection.rollback() }
        }
        assertEquals(listOf("true"), database.query("SELECT (to_regclass('jpgmq.topic_${rolledBack.id}') IS NULL)::text"))
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.storage_windows WHERE topic_id=${rolledBack.id}"))
    }

    @Test
    fun `binary records headers and tombstones round trip with database timestamps`() {
        val before = databaseTime()
        val bytes = ByteArray(256) { it.toByte() }
        val headers = listOf(Header("名前\u0000🙂", bytes), Header("same", byteArrayOf()), Header("same", byteArrayOf(0, -1)))
        val publisher = Publisher(source, topic)
        val first = publisher.publish(PublishRecord(bytes, bytes, headers, partition = 2))
        val results = publisher.publish(listOf(
            PublishRecord(null, key = byteArrayOf(), partition = 2),
            PublishRecord(byteArrayOf(), partition = 2),
        ))
        assertEquals(PublishedRecord(topic.id, 2, 0), first)
        assertEquals(listOf(1L, 2L), results.map { it.offset })
        val after = databaseTime()
        val rows = read(2)
        assertArrayEquals(bytes, rows[0].key)
        assertArrayEquals(bytes, rows[0].value)
        val decoded = decodeHeaders(rows[0].headers)
        assertEquals(headers.map { it.name }, decoded.map { it.name })
        headers.zip(decoded).forEach { (expected, actual) -> assertArrayEquals(expected.value, actual.value) }
        assertArrayEquals(byteArrayOf(), rows[1].key)
        assertNull(rows[1].value)
        assertNull(rows[2].key)
        assertArrayEquals(byteArrayOf(), rows[2].value)
        assertTrue(rows.all { !it.timestamp.isBefore(before) && !it.timestamp.isAfter(after) })
        assertEquals(listOf(1L, 2L), read(2, from = 1, limit = 2).map { it.offset })
        assertEquals(emptyList<Row>(), read(2, from = 3))
    }

    @Test
    fun `callers may reuse binary buffers and header lists after publish returns`() {
        val key = byteArrayOf(1, 2)
        val value = byteArrayOf(3, 4)
        val headerValue = byteArrayOf(5, 6)
        val headers = mutableListOf(Header("h", headerValue))
        Publisher(source, topic).publish(PublishRecord(value, key, headers, partition = 0))
        key.fill(9)
        value.fill(9)
        headerValue.fill(9)
        headers.clear()
        val stored = read(0).single()
        assertArrayEquals(byteArrayOf(1, 2), stored.key)
        assertArrayEquals(byteArrayOf(3, 4), stored.value)
        val decoded = decodeHeaders(stored.headers).single()
        assertEquals("h", decoded.name)
        assertArrayEquals(byteArrayOf(5, 6), decoded.value)
    }

    @Test
    fun `key mapping is deterministic unsigned Murmur3 and null keys distribute round robin`() {
        val keyed = createTopic(TopicConfig("mapping", 7))
        val publisher = Publisher(source, keyed)
        for ((key, hash) in listOf(
            byteArrayOf() to 0L,
            "foo".toByteArray() to 0xf6a5c420L,
            "hello".toByteArray() to 0x248bfa47L,
            ByteArray(4) { it.toByte() } to 0xf4c0ec39L,
        )) {
            repeat(2) {
                assertEquals((hash % 7).toInt(), publisher.publish(PublishRecord(byteArrayOf(1), key)).partition)
            }
        }
        val nulls = publisher.publish(List(28) { PublishRecord(byteArrayOf(2)) })
        assertEquals((0..6).associateWith { 4 }, nulls.groupingBy { it.partition }.eachCount())
        assertEquals(6, publisher.publish(PublishRecord(byteArrayOf(1), "foo".toByteArray(), partition = 6)).partition)
    }

    @Test
    fun `batch results preserve input order and sequential offsets within each partition`() {
        val publisher = Publisher(source, topic)
        val inputs = List(2500) { PublishRecord(it.toString().toByteArray(), partition = (3 - it % 4)) }
        val results = publisher.publish(inputs)
        val next = LongArray(4)
        results.forEachIndexed { index, result ->
            val partition = 3 - index % 4
            assertEquals(PublishedRecord(topic.id, partition, next[partition]++), result)
        }
        repeat(4) { partition ->
            val rows = read(partition)
            assertEquals((0L until 625L).toList(), rows.map { it.offset })
            assertEquals(inputs.filter { it.partition == partition }.map { String(it.value!!) }, rows.map { String(it.value!!) })
        }
        assertEquals(listOf("625", "625", "625", "625"), counters())
    }

    @Test
    fun `compacted topics reject null keys while empty keys and keyed tombstones are valid`() {
        val compacted = createTopic(TopicConfig("compacted", 2, compacted = true))
        val publisher = Publisher(source, compacted)
        assertThrows(IllegalArgumentException::class.java) { publisher.publish(PublishRecord(null)) }
        assertThrows(IllegalArgumentException::class.java) {
            publisher.publish(listOf(PublishRecord(byteArrayOf(1), byteArrayOf(1)), PublishRecord(null, partition = 0)))
        }
        assertEquals(0L, publisher.publish(PublishRecord(null, byteArrayOf(), partition = 0)).offset)
        val failure = assertThrows(SQLException::class.java) {
            database.execute("INSERT INTO jpgmq.topic_${compacted.id} (window_id, partition_id, record_offset) VALUES (0, 0, 100)")
        }
        assertEquals("23502", failure.sqlState)
    }

    @Test
    fun `empty and invalid inputs borrow no connection`() {
        val neverBorrow = object : DataSource by source {
            override fun getConnection(): Connection = error("Input validation must precede borrowing")
        }
        val publisher = Publisher(neverBorrow, topic)
        assertEquals(emptyList<PublishedRecord>(), publisher.publish(emptyList()))
        for (partition in listOf(-1, 4, Int.MAX_VALUE)) {
            assertThrows(IllegalArgumentException::class.java) { publisher.publish(PublishRecord(null, partition = partition)) }
        }
        assertThrows(IllegalArgumentException::class.java) {
            publisher.publish(PublishRecord(null, headers = listOf(Header("\uD800", byteArrayOf()))))
        }
    }

    @Test
    fun `failed second insert chunk rolls back the entire multi partition batch and counters`() {
        database.execute("ALTER TABLE $table ADD CONSTRAINT test_failure CHECK (value IS NULL OR value <> decode('ff','hex'))")
        val publisher = Publisher(source, topic)
        val inputs = List(1500) { index ->
            PublishRecord(if (index == 1499) byteArrayOf(-1) else byteArrayOf(1), partition = if (index < 1100) 0 else 1)
        }
        val failure = assertThrows(PublicationException::class.java) { publisher.publish(inputs) }
        assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
        assertEquals("23514", failure.sqlState)
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM $table"))
        assertEquals(listOf("0", "0", "0", "0"), counters())
        database.execute("ALTER TABLE $table DROP CONSTRAINT test_failure")
        assertEquals(listOf(0L, 0L), publisher.publish(listOf(
            PublishRecord(null, partition = 0), PublishRecord(null, partition = 1),
        )).map { it.offset })
    }

    @Test
    fun `a trigger suppressing an insert cannot silently partially publish a batch`() {
        database.execute("""
            CREATE FUNCTION public.suppress_append() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.value = decode('ff', 'hex') THEN RETURN NULL; END IF;
                RETURN NEW;
            END $$
        """.trimIndent())
        database.execute("CREATE TRIGGER suppress_append BEFORE INSERT ON $table FOR EACH ROW EXECUTE FUNCTION public.suppress_append()")
        val failure = assertThrows(PublicationException::class.java) {
            Publisher(source, topic).publish(listOf(
                PublishRecord(byteArrayOf(1), partition = 0), PublishRecord(byteArrayOf(-1), partition = 1),
            ))
        }
        assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
        assertEquals("P0001", failure.sqlState)
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM $table"))
        assertEquals(listOf("0", "0", "0", "0"), counters())
    }

    @Test
    fun `offset exhaustion rolls back publishing across all requested partitions`() {
        database.execute("UPDATE jpgmq.partition_offsets SET next_offset=${Long.MAX_VALUE} WHERE topic_id=${topic.id} AND partition_id=1")
        val publisher = Publisher(source, topic)
        assertThrows(ArithmeticException::class.java) {
            publisher.publish(listOf(PublishRecord(null, partition = 0), PublishRecord(null, partition = 1)))
        }
        assertEquals(emptyList<Row>(), read(0))
        assertEquals(listOf("0", Long.MAX_VALUE.toString(), "0", "0"), counters())
        assertEquals(0L, publisher.publish(PublishRecord(null, partition = 0)).offset)
    }

    @Test
    fun `a reader cannot see later offsets while an earlier publisher is blocked`() {
        installGate()
        source.connection.use { gate ->
            gate.autoCommit = false
            scalar(gate, "SELECT pg_advisory_xact_lock(91003)")
            val gatePid = scalar(gate, "SELECT pg_backend_pid()").toInt()
            val first = executor.submit(Callable {
                Publisher(namedSource("jpgmq-early"), topic).publish(PublishRecord("blocked".toByteArray(), partition = 0))
            })
            var later: java.util.concurrent.Future<PublishedRecord>? = null
            try {
                val firstPid = awaitBlocked("jpgmq-early", gatePid)
                later = executor.submit(Callable {
                    Publisher(namedSource("jpgmq-later"), topic).publish(PublishRecord("later".toByteArray(), partition = 0))
                })
                awaitBlocked("jpgmq-later", firstPid)
                assertFalse(first.isDone)
                assertFalse(later.isDone)
                assertEquals(emptyList<Row>(), read(0))
                val independent = executor.submit(Callable {
                    Publisher(source, topic).publish(PublishRecord("independent".toByteArray(), partition = 1))
                })
                assertEquals(0L, independent.get(10, TimeUnit.SECONDS).offset)
                assertEquals(listOf("independent"), read(1).map { String(it.value!!) })
                assertEquals(emptyList<Row>(), read(0))
            } finally {
                gate.commit()
            }
            assertEquals(0L, first.get(15, TimeUnit.SECONDS).offset)
            assertEquals(1L, checkNotNull(later).get(15, TimeUnit.SECONDS).offset)
        }
        assertEquals(listOf(0L, 1L), read(0).map { it.offset })
        assertEquals(listOf("blocked", "later"), read(0).map { String(it.value!!) })
    }

    @Test
    fun `concurrent publishers preserve per partition input order without deadlocks`() {
        val start = CyclicBarrier(8)
        val publisher = Publisher(source, topic)
        val futures = List(8) { writer ->
            executor.submit(Callable {
                start.await(15, TimeUnit.SECONDS)
                publisher.publish(List(40) { index ->
                    PublishRecord("$writer:$index".toByteArray(), partition = if (writer % 2 == 0) index % 4 else 3 - index % 4)
                })
            })
        }
        futures.forEach { assertEquals(40, it.get(20, TimeUnit.SECONDS).size) }
        repeat(4) { partition ->
            assertEquals((0L until 80L).toList(), read(partition).map { it.offset })
        }
        assertEquals(listOf("80", "80", "80", "80"), counters())
    }

    @Test
    fun `commit transport failures report uncertainty without retries regardless of actual server outcome`() {
        for (afterCommit in listOf(false, true)) {
            val attempts = AtomicInteger()
            val publisher = Publisher(faultSource(afterCommit, attempts), topic)
            val failure = assertThrows(PublicationException::class.java) {
                publisher.publish(PublishRecord(byteArrayOf(1), partition = if (afterCommit) 1 else 0))
            }
            assertEquals(PublicationOutcome.UNKNOWN, failure.outcome)
            assertEquals("08007", failure.sqlState)
            assertEquals(emptyList<PublishedRecord>(), failure.records)
            assertEquals(1, attempts.get())
            assertEquals(if (afterCommit) 1 else 0, read(if (afterCommit) 1 else 0).size)
        }
        assertEquals(listOf("0", "1", "0", "0"), counters())
    }

    @Test
    fun `a deferred constraint failure at commit reports a known rollback`() {
        database.execute("""
            CREATE FUNCTION public.reject_commit() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'commit rejected' USING ERRCODE = '23514'; END $$
        """.trimIndent())
        database.execute("""
            CREATE CONSTRAINT TRIGGER reject_commit AFTER INSERT ON ${table}_w0
            DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION public.reject_commit()
        """.trimIndent())
        val failure = assertThrows(PublicationException::class.java) {
            Publisher(source, topic).publish(PublishRecord(null, partition = 0))
        }
        assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
        assertEquals("23514", failure.sqlState)
        assertEquals(emptyList<Row>(), read(0))
        assertEquals(listOf("0", "0", "0", "0"), counters())
    }

    @Test
    fun `cleanup failure after successful commit reports committed results`() {
        val publisher = Publisher(faultSource(null, AtomicInteger(), closeFailure = true), topic)
        val failure = assertThrows(PublicationException::class.java) {
            publisher.publish(PublishRecord(null, partition = 0))
        }
        assertEquals(PublicationOutcome.COMMITTED, failure.outcome)
        assertEquals(listOf(PublishedRecord(topic.id, 0, 0)), failure.records)
        assertEquals(listOf(0L), read(0).map { it.offset })
    }

    @Test
    fun `unchecked cleanup errors after a successful commit preserve committed results`() {
        val publisher = Publisher(faultSource(null, AtomicInteger(), uncheckedCloseFailure = true), topic)
        val failure = assertThrows(PublicationException::class.java) { publisher.publish(PublishRecord(null, partition = 0)) }
        assertEquals(PublicationOutcome.COMMITTED, failure.outcome)
        assertEquals(listOf(PublishedRecord(topic.id, 0, 0)), failure.records)
        assertTrue(failure.cause is IllegalStateException)
        assertEquals(listOf(0L), read(0).map { it.offset })
        assertEquals(listOf("1", "0", "0", "0"), counters())
    }

    @Test
    fun `unchecked cleanup errors do not replace an insert failure and rollback outcome`() {
        database.execute("ALTER TABLE $table ADD CONSTRAINT test_failure CHECK (value IS NULL OR value <> decode('ff','hex'))")
        val publisher = Publisher(faultSource(null, AtomicInteger(), uncheckedCloseFailure = true), topic)
        val failure = assertThrows(PublicationException::class.java) { publisher.publish(PublishRecord(byteArrayOf(-1), partition = 0)) }
        assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
        assertEquals("23514", failure.sqlState)
        assertTrue(failure.suppressed.single() is IllegalStateException)
        assertEquals(emptyList<Row>(), read(0))
        assertEquals(listOf("0", "0", "0", "0"), counters())
    }

    @Test
    fun `window pointer changes wait for append transactions and sequential reads span windows`() {
        installGate()
        source.connection.use { connection ->
            connection.autoCommit = false
            StorageWindows.provision(connection, topic, 1)
            connection.commit()
        }
        source.connection.use { gate ->
            gate.autoCommit = false
            scalar(gate, "SELECT pg_advisory_xact_lock(91003)")
            val early = executor.submit(Callable {
                Publisher(namedSource("jpgmq-window-early"), topic).publish(PublishRecord("blocked".toByteArray(), partition = 0))
            })
            val gatePid = scalar(gate, "SELECT pg_backend_pid()").toInt()
            var change: java.util.concurrent.Future<*>? = null
            try {
                val writerPid = awaitBlocked("jpgmq-window-early", gatePid)
                change = executor.submit {
                    namedSource("jpgmq-window-change").connection.use { connection ->
                        connection.autoCommit = false
                        StorageWindows.activate(connection, topic, 1)
                        connection.commit()
                    }
                }
                awaitBlocked("jpgmq-window-change", writerPid)
                assertFalse(change.isDone)
            } finally {
                gate.commit()
            }
            early.get(15, TimeUnit.SECONDS)
            checkNotNull(change).get(15, TimeUnit.SECONDS)
        }
        Publisher(source, topic).publish(PublishRecord("next".toByteArray(), partition = 0))
        assertEquals(listOf(0L, 1L), read(0).map { it.window })
        assertEquals(listOf(0L, 1L), read(0).map { it.offset })
    }

    @Test
    fun `record constraints reject invalid logical partitions windows offsets and duplicate positions`() {
        Publisher(source, topic).publish(PublishRecord(null, partition = 0))
        for ((sql, state) in listOf(
            "INSERT INTO $table (window_id, partition_id, record_offset) VALUES (0,-1,1)" to "23514",
            "INSERT INTO $table (window_id, partition_id, record_offset) VALUES (0,4,1)" to "23514",
            "INSERT INTO $table (window_id, partition_id, record_offset) VALUES (1,0,1)" to "23514",
            "INSERT INTO $table (window_id, partition_id, record_offset) VALUES (0,0,-1)" to "23514",
            "INSERT INTO $table (window_id, partition_id, record_offset) VALUES (0,0,0)" to "23505",
            "INSERT INTO $table (window_id, partition_id, record_offset,headers) VALUES (0,0,1,decode('0200000000','hex'))" to "23514",
            "UPDATE jpgmq.topics SET active_window=99 WHERE id=${topic.id}" to "23503",
        )) {
            assertEquals(state, assertThrows(SQLException::class.java) { database.execute(sql) }.sqlState)
        }
    }

    @Test
    fun `failed connection close still releases committed publication without losing its result`() {
        val failClose = AtomicBoolean(true)
        val ds = object : DataSource by source {
            override fun getConnection(): Connection {
                val actual = source.connection
                return object : Connection by actual {
                    override fun close() {
                        if (failClose.compareAndSet(true, false)) throw SQLException("close failed before releasing connection", "08006")
                        actual.close()
                    }
                }
            }
        }
        val failure = assertThrows(PublicationException::class.java) {
            Publisher(ds, topic).publish(PublishRecord(null, partition = 0))
        }
        assertEquals(PublicationOutcome.COMMITTED, failure.outcome)
        assertEquals(listOf(PublishedRecord(topic.id, 0, 0)), failure.records)
        assertEquals(listOf(0L), read(0).map { it.offset })
        source.assertReleased()
    }

    @Test
    fun `publishing rejects a borrowed connection already in a transaction without committing it`() {
        database.execute("CREATE TABLE public.unrelated_work (value integer)")
        val ds = object : DataSource by source {
            override fun getConnection(): Connection = source.connection.apply {
                autoCommit = false
                createStatement().use { it.execute("INSERT INTO public.unrelated_work VALUES (42)") }
            }
        }
        assertThrows(IllegalArgumentException::class.java) {
            Publisher(ds, topic).publish(PublishRecord(null, partition = 0))
        }
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM public.unrelated_work"))
        assertEquals(emptyList<Row>(), read(0))
        assertEquals(listOf("0", "0", "0", "0"), counters())
        source.assertReleased()
    }

    private fun createTopic(config: TopicConfig): Topic = source.connection.use { connection ->
        connection.autoCommit = false
        Jpgmq.createTopic(connection, config).also { connection.commit() }
    }

    private fun installGate() {
        database.execute("""
            CREATE FUNCTION public.block_append() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF NEW.value = convert_to('blocked', 'UTF8') THEN PERFORM pg_advisory_xact_lock(91003); END IF;
                RETURN NEW;
            END $$
        """.trimIndent())
        database.execute("CREATE TRIGGER block_append BEFORE INSERT ON $table FOR EACH ROW EXECUTE FUNCTION public.block_append()")
    }

    private fun namedSource(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.also { connection ->
            connection.createStatement().use { it.execute("SET application_name='$name'") }
        }
    }

    private fun faultSource(
        afterCommit: Boolean?,
        attempts: AtomicInteger,
        closeFailure: Boolean = false,
        uncheckedCloseFailure: Boolean = false,
    ): DataSource =
        object : DataSource by source {
            override fun getConnection(): Connection {
                val actual = source.connection
                return Proxy.newProxyInstance(Connection::class.java.classLoader, arrayOf(Connection::class.java)) { _, method, args ->
                    if (method.name == "commit") {
                        attempts.incrementAndGet()
                        if (afterCommit == false) throw SQLException("Commit response lost", "08006")
                    }
                    val result = try {
                        method.invoke(actual, *(args ?: emptyArray()))
                    } catch (error: InvocationTargetException) {
                        throw error.cause!!
                    }
                    if (method.name == "commit" && afterCommit == true) throw SQLException("Commit response lost", "08006")
                    if (method.name == "close" && closeFailure) throw SQLException("Close response lost", "08006")
                    if (method.name == "close" && uncheckedCloseFailure) throw IllegalStateException("Pool cleanup failed")
                    result
                } as Connection
            }
        }

    private fun awaitBlocked(name: String, blocker: Int): Int {
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
        source.connection.use { observer ->
            observer.prepareStatement("SELECT pid FROM pg_stat_activity WHERE datname=current_database() AND application_name=? AND ?=ANY(pg_blocking_pids(pid))").use { statement ->
                statement.setString(1, name)
                statement.setInt(2, blocker)
                do {
                    val pid = statement.executeQuery().use { if (it.next()) it.getInt(1) else null }
                    if (pid != null) return pid
                } while (System.nanoTime() < deadline)
            }
        }
        throw AssertionError("$name did not block behind $blocker")
    }

    private fun read(partition: Int, from: Long = 0, limit: Int = 10000): List<Row> = source.connection.use { connection ->
        connection.prepareStatement("SELECT record_offset,key,value,headers,appended_at,window_id FROM $table WHERE partition_id=? AND record_offset>=? ORDER BY record_offset LIMIT ?").use { statement ->
            statement.setInt(1, partition)
            statement.setLong(2, from)
            statement.setInt(3, limit)
            statement.executeQuery().use { result ->
                buildList {
                    while (result.next()) add(Row(result.getLong(1), result.getBytes(2), result.getBytes(3), result.getBytes(4), result.getObject(5, OffsetDateTime::class.java).toInstant(), result.getLong(6)))
                }
            }
        }
    }

    private fun decodeHeaders(bytes: ByteArray): List<Header> = DataInputStream(ByteArrayInputStream(bytes)).use { input ->
        assertEquals(1, input.readUnsignedByte())
        List(input.readInt()) {
            val name = String(input.readNBytes(input.readInt()), Charsets.UTF_8)
            Header(name, input.readNBytes(input.readInt()))
        }.also { assertEquals(0, input.available()) }
    }

    private fun databaseTime(): Instant = source.connection.use { connection ->
        connection.createStatement().use { statement ->
            statement.executeQuery("SELECT clock_timestamp()").use { it.next(); it.getObject(1, OffsetDateTime::class.java).toInstant() }
        }
    }

    private fun scalar(connection: Connection, sql: String): String = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { it.next(); it.getString(1) }
    }

    private fun counters(): List<String> = database.query("SELECT next_offset FROM jpgmq.partition_offsets WHERE topic_id=${topic.id} ORDER BY partition_id")

    private data class Row(val offset: Long, val key: ByteArray?, val value: ByteArray?, val headers: ByteArray, val timestamp: Instant, val window: Long)
}
