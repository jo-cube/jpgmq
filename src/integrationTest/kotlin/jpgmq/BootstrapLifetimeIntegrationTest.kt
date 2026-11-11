package jpgmq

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
import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

class BootstrapLifetimeIntegrationTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource
    private lateinit var topic: Topic
    private val consumers = mutableListOf<Consumer>()
    private val config = GroupConfig("view", lease = Duration.ofDays(1))

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        Jpgmq.initialize(source)
        topic = transaction { Jpgmq.createTopic(it, TopicConfig("state", 2, true, Duration.ofMillis(1))) }
    }

    @AfterEach
    fun cleanup() {
        try {
            consumers.forEach { try { it.close() } catch (error: ConsumerFailedException) { assertNotNull(it.failure, error.toString()) } }
        } finally { database.close() }
    }

    @Test
    fun `abandoned bootstrap releases its cap without completing or changing progress`() {
        val consumer = protectedBase()
        consumer.close() // Membership loss alone does not discard the protected prefix.
        assertNull(Compaction.compact(source, topic))
        expireDeadline()
        assertEquals(2L, Compaction.compact(source, topic)!!.targetOffset)
        assertEquals(listOf("0:0:false:true", "1:0:false:true"), database.query("""
            SELECT partition_id||':'||next_offset||':'||bootstrap_complete||':'||(bootstrap_valid_until IS NULL)
            FROM jpgmq.group_assignments ORDER BY partition_id
        """.trimIndent()))
        assertTrue(Retention.reclaim(source, topic))
        assertEquals(listOf(1L), PartitionReader(source, topic).use { it.read(0, 0).records.map { r -> r.offset } })
        val error = assertThrows(BootstrapExpiredException::class.java) { resume() }
        assertEquals(config.name, error.group)
        assertTrue(error.partitions.contains(0))
        assertTrue(error.message!!.contains("fresh Consumer.bootstrap"))
        assertThrows(BootstrapExpiredException::class.java) { Consumer(source, topic, config) }
        val fresh = start()
        assertEquals(2L, fresh.bootstrapProgress().getValue(0).targetOffset)
        val batch = fresh.poll(wait = Duration.ZERO)
        assertEquals(listOf("new"), batch.records.map { String(it.value!!) })
        fresh.commit(batch)
        assertTrue(fresh.bootstrapProgress().values.all { it.complete && !it.expired && it.validUntil == null })
    }

    @Test
    fun `outstanding completion batch expires during processing even before maintenance runs`() {
        publish("old")
        val consumer = start()
        val batch = consumer.poll(wait = Duration.ZERO)
        assertEquals(setOf(0, 1), batch.bootstrapCompletions)
        expireDeadline()
        assertTrue(consumer.bootstrapProgress().values.all { it.expired && !it.complete })
        assertThrows(BootstrapExpiredException::class.java) { consumer.commit(batch) }
        assertEquals(listOf("0:false", "0:false"), progress())
        assertEquals(listOf("true", "true"), database.query("SELECT (bootstrap_valid_until IS NOT NULL)::text FROM jpgmq.group_assignments"))
    }

    @Test
    fun `maintenance invalidation fences an already returned partial batch`() {
        val consumer = protectedBase()
        val batch = consumer.poll(maxRecords = 1, wait = Duration.ZERO)
        expireDeadline()
        drain()
        assertThrows(BootstrapExpiredException::class.java) { consumer.commit(batch) }
        assertEquals(listOf("0:false", "0:false"), progress())
    }

    @Test
    fun `cached poll state is checked again and an empty partition cannot hide expiry`() {
        publish("a", "a"); publish("b", "b")
        val consumer = start()
        val first = consumer.poll(maxRecords = 1, wait = Duration.ZERO)
        consumer.commit(first)
        expireDeadline()
        assertThrows(BootstrapExpiredException::class.java) { consumer.poll(wait = Duration.ZERO) }
        assertEquals(listOf("1:false", "0:false"), progress())
    }

    @Test
    fun `renewal permits a long rebuild but does not commit or alter its boundary`() {
        val consumer = protectedBase()
        val pending = consumer.poll(wait = Duration.ZERO)
        repeat(3) {
            database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()+interval '1 minute'")
            val before = consumer.bootstrapProgress()
            val renewed = consumer.renewBootstrap()
            assertEquals(setOf(0, 1), renewed.keys)
            renewed.forEach { (p, until) -> assertTrue(until > checkNotNull(before.getValue(p).validUntil)) }
            assertEquals(listOf("0:false", "0:false"), progress())
            assertEquals(1L, consumer.bootstrapProgress().getValue(0).targetOffset)
            assertNull(Compaction.compact(source, topic))
        }
        consumer.commit(pending)
        assertTrue(consumer.renewBootstrap().isEmpty())
        drain()
        val later = consumer.poll(wait = Duration.ZERO)
        assertEquals(listOf(1L), later.records.map { it.offset })
        consumer.commit(later)
    }

    @Test
    fun `expired renewal never revives a prefix even while its old cap is still present`() {
        val consumer = protectedBase()
        expireDeadline()
        assertThrows(BootstrapExpiredException::class.java) { consumer.renewBootstrap() }
        assertEquals(listOf("0:false", "0:false"), progress())
        assertThrows(ConsumerFailedException::class.java) { consumer.close() }
        assertThrows(BootstrapExpiredException::class.java) { resume() }
        drain()
        assertEquals(listOf("true", "true"), database.query("SELECT (bootstrap_valid_until IS NULL)::text FROM jpgmq.group_assignments"))
    }

    @Test
    fun `one expired partition does not invalidate another group or another owner`() {
        publish("old", partition = 0); publish("other", partition = 1)
        rotate(1); drain()
        val first = start()
        val otherConfig = config.copy(name = "other")
        val other = Consumer.bootstrap(source, topic, otherConfig).also(consumers::add)
        val second = resume()
        val ownerIds = database.query("SELECT member_id::text FROM jpgmq.group_assignments WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='view') ORDER BY partition_id")
        val p0 = if (ownerIds[0] == first.memberId.toString()) first else second
        val p1 = if (p0 === first) second else first
        expireDeadline("view", setOf(0))
        assertEquals(setOf(1), p1.renewBootstrap().keys)
        assertEquals(setOf(0, 1), other.renewBootstrap().keys)
        publish("new", partition = 0); publish("newer", partition = 1); rotate(2)
        assertNull(Compaction.compact(source, topic)) // Other group still protects both B=1 boundaries.
        val b1 = p1.poll(wait = Duration.ZERO); assertEquals(setOf(1), b1.bootstrapCompletions); p1.commit(b1)
        assertTrue(other.bootstrapProgress().values.none { it.expired })
        val b2 = other.poll(wait = Duration.ZERO); other.commit(b2)
        assertThrows(BootstrapExpiredException::class.java) { p0.poll(wait = Duration.ZERO) }
        drain()
        assertEquals(listOf("2", "2"), database.query("SELECT next_offset::text FROM jpgmq.compaction_frontiers ORDER BY partition_id"))
    }

    @Test
    fun `a validated completion pins its protection past the deadline until commit`() {
        val consumer = protectedBase()
        val batch = consumer.poll(wait = Duration.ZERO)
        val until = shortDeadline()
        source.connection.use { connection ->
            connection.autoCommit = false
            GroupProgress.commit(connection, member(consumer), batch.commits, batch.bootstrapCompletions)
            awaitDeadline(until)
            assertNull(Compaction.compact(source, topic)) // Expiry skips locked rows, keeps the old visible cap.
            assertEquals(listOf("1", "0"), database.query("SELECT next_offset::text FROM jpgmq.compaction_frontiers ORDER BY partition_id"))
            connection.commit()
        }
        assertTrue(consumer.bootstrapProgress().values.all { it.complete && !it.expired })
        drain()
        assertEquals(2L, frontier())
    }

    @Test
    fun `a validated renewal and expiry serialize without losing protection`() {
        val consumer = protectedBase()
        val until = shortDeadline()
        source.connection.use { connection ->
            connection.autoCommit = false
            val owned = checkNotNull(ConsumerGroups.lockAssignments(connection, member(consumer)))
            val renewed = GroupProgress.renewBootstrap(connection, member(consumer), owned)
            awaitDeadline(until)
            assertNull(Compaction.compact(source, topic))
            connection.commit()
            assertEquals(renewed, consumer.bootstrapProgress().mapValues { it.value.validUntil })
        }
        assertNull(Compaction.compact(source, topic))
        consumer.commit(consumer.poll(wait = Duration.ZERO))
        drain()
    }

    @Test
    fun `invalidation that wins the lock cannot be undone by a waiting renewal`() {
        val consumer = protectedBase()
        expireDeadline()
        val executor = Executors.newSingleThreadExecutor()
        try {
            source.connection.use { connection ->
                connection.autoCommit = false
                assertEquals(2, expire(connection))
                val blocker = pid(connection)
                val future = executor.submit<Throwable?> {
                    try { transaction(named("renew-expired")) { GroupProgress.renewBootstrap(it, member(consumer), mapOf(0 to 1L, 1 to 1L)) }; null }
                    catch (error: Throwable) { error }
                }
                awaitBlocked("renew-expired", blocker)
                connection.commit()
                assertInstanceOf(BootstrapExpiredException::class.java, future.get(10, TimeUnit.SECONDS))
            }
        } finally { executor.shutdownNow() }
        assertEquals(listOf("0:false", "0:false"), progress())
        assertEquals(listOf("true", "true"), database.query("SELECT (bootstrap_valid_until IS NULL)::text FROM jpgmq.group_assignments"))
    }

    @Test
    fun `read transaction pins its prefix but new reads after expiry fail`() {
        val consumer = protectedBase()
        val until = shortDeadline()
        source.connection.use { connection ->
            connection.autoCommit = false
            val owned = checkNotNull(ConsumerGroups.lockAssignments(connection, member(consumer)))
            GroupProgress.validateBootstrap(connection, member(consumer).groupId, owned.keys)
            awaitDeadline(until)
            assertNull(Compaction.compact(source, topic))
            val read = PartitionPoller(source, topic, mapOf(0 to 0L, 1 to 0L), mapOf(0 to 1L, 1 to 0L)).use { it.poll(connection) }
            assertEquals(listOf("old"), read.records.map { String(it.value!!) })
            connection.commit()
        }
        drain()
        assertThrows(BootstrapExpiredException::class.java) { consumer.poll(wait = Duration.ZERO) }
    }

    @Test
    fun `renewal and invalidation both roll back without changing durable progress`() {
        val consumer = protectedBase()
        val before = consumer.bootstrapProgress()
        source.connection.use { connection ->
            connection.autoCommit = false
            val owned = checkNotNull(ConsumerGroups.lockAssignments(connection, member(consumer)))
            GroupProgress.renewBootstrap(connection, member(consumer), owned)
            connection.rollback()
        }
        assertEquals(before, consumer.bootstrapProgress())
        expireDeadline()
        source.connection.use { connection ->
            connection.autoCommit = false
            assertEquals(2, expire(connection))
            connection.rollback()
        }
        assertEquals(listOf("false", "false"), database.query("SELECT (bootstrap_valid_until IS NULL)::text FROM jpgmq.group_assignments"))
        assertEquals(listOf("0:false", "0:false"), progress())
        drain()
        assertEquals(2L, frontier())
    }

    @Test
    fun `lost invalidation commit response is recoverable without resurrecting the prefix`() {
        val consumer = protectedBase()
        expireDeadline()
        val once = AtomicBoolean(true)
        val broken = faultSource { connection, method, args ->
            val result = invoke(connection, method, args)
            if (method.name == "commit" && once.compareAndSet(true, false)) throw SQLException("lost invalidation reply", "08006")
            result
        }
        assertEquals("08006", assertThrows(SQLException::class.java) { transaction(broken) { expire(it) } }.sqlState)
        assertEquals(listOf("true", "true"), database.query("SELECT (bootstrap_valid_until IS NULL)::text FROM jpgmq.group_assignments"))
        consumer.close()
        assertThrows(BootstrapExpiredException::class.java) { resume() }
        drain()
        val fresh = start(); fresh.commit(fresh.poll(wait = Duration.ZERO))
        assertTrue(fresh.bootstrapProgress().values.all { it.complete })
    }

    @Test
    fun `lost renewal response leaves an inspectable deadline and does not acknowledge a batch`() {
        publish("old")
        val once = AtomicBoolean(false)
        val broken = faultSource { connection, method, args ->
            val result = invoke(connection, method, args)
            if (method.name == "commit" && once.compareAndSet(true, false)) throw SQLException("lost renewal reply", "08006")
            result
        }
        val consumer = Consumer.bootstrap(broken, topic, config).also(consumers::add)
        val pending = consumer.poll(wait = Duration.ZERO)
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()+interval '1 minute'")
        once.set(true)
        assertEquals("08006", assertThrows(SQLException::class.java) { consumer.renewBootstrap() }.sqlState)
        assertEquals(listOf("0:false", "0:false"), progress())
        assertThrows(ConsumerFailedException::class.java) { consumer.close() }
        val recovered = resume()
        assertTrue(recovered.bootstrapProgress().values.all { !it.expired })
        assertThrows(IllegalArgumentException::class.java) { recovered.commit(pending) }
        recovered.commit(recovered.poll(wait = Duration.ZERO))
    }

    @Test
    fun `new membership does not automatically extend deadlines and expired identity cannot renew`() {
        publish("old")
        val consumer = start()
        val before = consumer.bootstrapProgress()
        transaction { assertNotNull(ConsumerGroups.heartbeat(it, member(consumer))) }
        assertEquals(before, consumer.bootstrapProgress())
        database.execute("UPDATE jpgmq.group_members SET lease_until=clock_timestamp()-interval '1 second'")
        val replacement = resume()
        assertEquals(before, replacement.bootstrapProgress())
        assertThrows(StaleOwnershipException::class.java) {
            transaction { GroupProgress.renewBootstrap(it, member(consumer), mapOf(0 to 1L)) }
        }
        replacement.commit(replacement.poll(wait = Duration.ZERO))
    }

    @Test
    fun `deadline is evaluated after a row lock wait even when the locked row never changes`() {
        val consumer = protectedBase()
        val until = shortDeadline()
        val executor = Executors.newSingleThreadExecutor()
        try {
            source.connection.use { connection ->
                connection.autoCommit = false
                connection.createStatement().use { statement ->
                    statement.executeQuery("SELECT partition_id FROM jpgmq.group_assignments ORDER BY group_id,partition_id FOR NO KEY UPDATE").use { rows -> while (rows.next()) { } }
                }
                val blocker = pid(connection)
                val future = executor.submit<Throwable?> {
                    try { transaction(named("late-validation")) { GroupProgress.initialize(it, member(consumer), mapOf(0 to 1L)) }; null }
                    catch (error: Throwable) { error }
                }
                awaitBlocked("late-validation", blocker)
                awaitDeadline(until)
                connection.commit()
                assertInstanceOf(BootstrapExpiredException::class.java, future.get(10, TimeUnit.SECONDS))
            }
        } finally { executor.shutdownNow() }
    }

    @Test
    fun `a bounded maintenance pass eventually invalidates more than one thousand abandoned protections`() {
        val consumer = protectedBase()
        consumer.close()
        database.execute("""
            INSERT INTO jpgmq.consumer_groups(name,topic_id,initial_offset,lease_millis)
            SELECT 'abandoned_'||i,${topic.id},'LATEST',86400000 FROM generate_series(1,1002)i;
            INSERT INTO jpgmq.group_assignments(group_id,topic_id,partition_id,next_offset,bootstrap_target,bootstrap_valid_until)
            SELECT g.id,g.topic_id,0,0,1,clock_timestamp()-interval '1 second'
            FROM jpgmq.consumer_groups g WHERE g.name LIKE 'abandoned_%'
        """.trimIndent())
        expireDeadline()
        assertNull(Compaction.compact(source, topic))
        assertEquals(listOf("1000"), database.query("SELECT count(*) FROM jpgmq.group_assignments WHERE bootstrap_valid_until IS NULL"))
        assertEquals(2L, Compaction.compact(source, topic)!!.targetOffset)
        assertEquals(listOf("0"), database.query("SELECT count(*) FROM jpgmq.group_assignments WHERE bootstrap_valid_until IS NOT NULL"))
    }

    @Test
    fun `completed partitions never expire and selected reset clears only selected validity`() {
        publish("old")
        val consumer = start()
        consumer.commit(consumer.poll(wait = Duration.ZERO))
        consumer.close()
        assertEquals(0, transaction { expire(it) })
        Consumer(source, topic, config).use { assertTrue(it.bootstrapProgress().values.all { p -> p.complete && !p.expired }) }
        val fresh = start(); fresh.close()
        transaction { Jpgmq.resetOffsets(it, config.name, setOf(0), InitialOffset.LATEST) }
        assertEquals(listOf("0:true:true", "1:false:false"), database.query("""
            SELECT partition_id||':'||(bootstrap_target IS NULL)||':'||(bootstrap_valid_until IS NULL)
            FROM jpgmq.group_assignments ORDER BY partition_id
        """.trimIndent()))
    }

    @Test
    fun `renewal and compaction do not block publishing into the active window`() {
        val consumer = protectedBase()
        source.connection.use { connection ->
            connection.autoCommit = false
            val owned = checkNotNull(ConsumerGroups.lockAssignments(connection, member(consumer)))
            GroupProgress.renewBootstrap(connection, member(consumer), owned)
            val executor = Executors.newSingleThreadExecutor()
            try { assertEquals(2L, executor.submit<Long> { publish("active").offset }.get(10, TimeUnit.SECONDS)) }
            finally { executor.shutdownNow() }
            assertNull(Compaction.compact(source, topic))
            connection.commit()
        }
        consumer.commit(consumer.poll(wait = Duration.ZERO))
        drain()
    }

    @Test
    fun `V10 grants protected V9 prefixes a bounded lifetime without changing their state`() {
        TestDatabase().use { old ->
            val ds = old.dataSource()
            Flyway.configure().dataSource(ds).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("9").load().migrate()
            val t = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("legacy", 3, true)) }
            transaction(ds) { ConsumerGroups.create(it, t, GroupConfig("legacy")) }
            old.execute("""
                UPDATE jpgmq.group_assignments SET next_offset=0,bootstrap_target=0,bootstrap_complete=(partition_id=1)
                WHERE partition_id IN (0,1)
            """.trimIndent())
            Jpgmq.initialize(ds)
            assertEquals(listOf("0:false:false:true", "1:false:true:false", "2:true:false:false"), old.query("""
                SELECT partition_id||':'||(bootstrap_target IS NULL)||':'||bootstrap_complete||':'||
                    coalesce(bootstrap_valid_until BETWEEN clock_timestamp()+interval '59 minutes' AND clock_timestamp()+interval '61 minutes',false)
                FROM jpgmq.group_assignments ORDER BY partition_id
            """.trimIndent()))
            assertEquals(listOf("0", "0"), old.query("SELECT next_offset::text FROM jpgmq.group_assignments WHERE partition_id<2 ORDER BY partition_id"))
            assertThrows(SQLException::class.java) { old.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until='infinity' WHERE partition_id=0") }
            assertThrows(SQLException::class.java) { old.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp() WHERE partition_id=1") }
        }
    }

    private fun protectedBase(): Consumer {
        publish("old"); rotate(1); drain()
        assertEquals(1L, frontier())
        val consumer = start()
        publish("new"); rotate(2)
        assertNull(Compaction.compact(source, topic))
        return consumer
    }
    private fun start() = Consumer.bootstrap(source, topic, config).also(consumers::add)
    private fun resume() = Consumer.resumeBootstrap(source, topic, config).also(consumers::add)
    private fun member(consumer: Consumer) = GroupMember(database.query("SELECT id::text FROM jpgmq.consumer_groups WHERE name='view'").single().toLong(), consumer.memberId)
    private fun publish(value: String, key: String = "key", partition: Int = 0) = Publisher(source, topic).publish(PublishRecord(value.toByteArray(), key.toByteArray(), partition = partition))
    private fun rotate(id: Long) {
        transaction { StorageWindows.provision(it, topic, id) }; transaction { StorageWindows.activate(it, topic, id) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE state='sealed'")
    }
    private fun drain() { var n = 0; while (Compaction.compact(source, topic) != null) check(++n < 100) }
    private fun frontier() = database.query("SELECT next_offset::text FROM jpgmq.compaction_frontiers WHERE partition_id=0").single().toLong()
    private fun progress() = database.query("SELECT next_offset||':'||bootstrap_complete FROM jpgmq.group_assignments WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='view') ORDER BY partition_id")
    private fun expireDeadline(group: String = "view", partitions: Set<Int> = setOf(0, 1)) {
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()-interval '1 second' WHERE group_id=(SELECT id FROM jpgmq.consumer_groups WHERE name='$group') AND partition_id IN (${partitions.joinToString()}) AND NOT bootstrap_complete")
    }
    private fun shortDeadline(): Instant {
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()+interval '1 second' WHERE bootstrap_target IS NOT NULL AND NOT bootstrap_complete")
        return Instant.parse(database.query("SELECT to_char(min(bootstrap_valid_until) AT TIME ZONE 'UTC','YYYY-MM-DD\"T\"HH24:MI:SS.US\"Z\"') FROM jpgmq.group_assignments").single())
    }
    private fun awaitDeadline(until: Instant) {
        val limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        source.connection.use { connection -> connection.prepareStatement("SELECT clock_timestamp()>=?::timestamptz").use { statement ->
            statement.setString(1, until.toString())
            while (System.nanoTime() < limit) {
                if (statement.executeQuery().use { rows -> rows.next(); rows.getBoolean(1) }) return
                Thread.yield()
            }
        } }
        fail<Unit>("Database clock did not reach bootstrap deadline")
    }
    private fun expire(connection: Connection): Int {
        connection.prepareStatement("SELECT topic_id FROM jpgmq.compaction_state WHERE topic_id=? FOR UPDATE").use { statement ->
            statement.setLong(1, topic.id); statement.executeQuery().use { rows -> check(rows.next()) }
        }
        return BootstrapValidity.expire(connection, topic.id)
    }
    private fun <T> transaction(ds: DataSource = source, action: (Connection) -> T): T = ds.connection.use { connection ->
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } }
        catch (error: Throwable) { try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }; throw error }
    }
    private fun named(name: String): DataSource = object : DataSource by source {
        override fun getConnection(): Connection = source.connection.apply { createStatement().use { it.execute("SET application_name='$name'") } }
    }
    private fun pid(connection: Connection): Int = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next(); rows.getInt(1) } }
    private fun awaitBlocked(name: String, blocker: Int) {
        val limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(10)
        while (System.nanoTime() < limit) {
            if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='$name' AND $blocker=ANY(pg_blocking_pids(pid))").single() != "0") return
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
