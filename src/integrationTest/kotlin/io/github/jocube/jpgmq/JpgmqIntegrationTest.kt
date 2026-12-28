package io.github.jocube.jpgmq

import org.flywaydb.core.api.FlywayException
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Callable
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit

class JpgmqIntegrationTest {
    private lateinit var database: TestDatabase

    @BeforeEach
    fun createDatabase() {
        database = TestDatabase()
    }

    @AfterEach
    fun dropDatabase() {
        if (::database.isInitialized) database.close()
    }

    @Test
    fun `fresh initialization creates only schema metadata`() {
        val source = database.dataSource()
        Jpgmq.initialize(source)

        assertEquals(
            listOf("assignments", "cleanup_clock", "floors", "flyway_schema_history", "groups",
                "heads", "members", "segments", "topics"),
            database.query("SELECT tablename FROM pg_tables WHERE schemaname = 'jpgmq' ORDER BY tablename"),
        )
        assertEquals(listOf("true"), database.query(
            """
            SELECT (singleton AND rest_until='-infinity' AND looked_at='-infinity'
                AND reported_at='-infinity')::text FROM jpgmq.cleanup_clock
            """.trimIndent(),
        ))
        assertEquals(listOf("Managed by jpgmq"), database.query(
            "SELECT obj_description('jpgmq'::regnamespace)",
        ))
        assertEquals(listOf("1"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
        assertEquals(listOf(database.name), database.query(
            "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'jpgmq'",
        ))
        source.assertReleased()
    }

    @Test
    fun `repeated initialization preserves history and unrelated data`() {
        database.execute("CREATE TABLE public.application_data (value text)")
        database.execute("INSERT INTO public.application_data VALUES ('preserved')")
        val source = database.dataSource()
        Jpgmq.initialize(source)
        val history = history()

        repeat(3) { Jpgmq.initialize(source) }

        assertEquals(history, history())
        assertEquals(listOf("preserved"), database.query("SELECT value FROM public.application_data"))
        assertEquals(listOf("application_data"), database.query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'public'",
        ))
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `migrations return both pooled sessions with their exact search paths even after failure`(auto: Boolean) {
        oneSlot(database.dataSource()) {
            maximumPoolSize = 2
            isAutoCommit = auto
            isIsolateInternalQueries = true
            connectionInitSql = """SET search_path = "app, one", "O'Brien", public"""
        }.use { pool ->
            fun paths() = pool.connection.use { a -> pool.connection.use { b ->
                listOf(a, b).associate { c ->
                    assertEquals(auto, c.autoCommit)
                    c.createStatement().use { s ->
                        s.executeQuery("SELECT pg_backend_pid(), current_setting('search_path')").use {
                            it.next()
                            it.getInt(1) to it.getString(2)
                        }
                    }
                }
            } }
            val original = paths()
            assertEquals(setOf(""""app, one", "O'Brien", public"""), original.values.toSet())
            Jpgmq.initialize(pool)
            assertEquals(original, paths())
            database.execute("UPDATE jpgmq.flyway_schema_history SET checksum=0 WHERE version='1'")
            assertThrows(IllegalStateException::class.java) { Jpgmq.initialize(pool) }
            assertEquals(original, paths())
        }
    }

    @Test
    fun `independent data sources initialize a fresh database concurrently`() {
        initializeConcurrently()
        assertEquals(listOf("1"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
        val history = history()
        initializeConcurrently()
        assertEquals(history, history())
    }

    @Test
    fun `concurrent initialization recovers from a forced schema creation race`() {
        database.dataSource().connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("CREATE SCHEMA jpgmq") }
            // The uncommitted schema is invisible, so all initializers try to create it.
            initializeConcurrently {
                try {
                    val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(15)
                    var waiting: Int
                    do {
                        waiting = database.query(
                            """
                            SELECT count(*) FROM pg_stat_activity
                            WHERE datname = current_database() AND wait_event_type = 'Lock'
                              AND query LIKE 'CREATE SCHEMA%'
                            """.trimIndent(),
                        ).single().toInt()
                    } while (waiting < 8 && System.nanoTime() < deadline)
                    assertEquals(8, waiting, "All initializers must reach the schema creation race")
                } finally {
                    gate.commit()
                }
            }
        }
        assertEquals(listOf("1"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
    }

    @Test
    fun `an existing empty schema needs no database CREATE privilege`() {
        database.execute("CREATE SCHEMA jpgmq")
        database.executeAsAdmin("REVOKE CREATE ON DATABASE ${database.name} FROM ${database.name}")
        assertEquals(listOf("false"), database.query(
            "SELECT has_database_privilege(current_user, current_database(), 'CREATE')::text",
        ))
        Jpgmq.initialize(database.dataSource())
        assertEquals(listOf("1"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
    }

    @Test
    fun `PostgreSQL 17 is rejected before schema creation`() {
        TestDatabase(oldServer = true).use { old ->
            val source = old.dataSource()
            val failure = assertThrows(IllegalStateException::class.java) { Jpgmq.initialize(source) }
            assertTrue(failure.message.orEmpty().contains("PostgreSQL 18 or newer"))
            assertTrue(failure.message.orEmpty().contains("1700"))
            assertEquals(emptyList<String>(), old.query(
                "SELECT nspname FROM pg_namespace WHERE nspname = 'jpgmq'",
            ))
            source.assertReleased()
        }
    }

    @Test
    fun `topic operations explain how to initialize an empty database`() {
        val source = database.dataSource()
        for (call in listOf({ Jpgmq.createTopic(source, TopicConfig("events", 1)) }, { Jpgmq.openTopic(source, "events") })) {
            val failure = assertThrows(SQLException::class.java) { call() }
            assertTrue("Jpgmq.initialize" in failure.message!! && "owner" in failure.message!!, failure.message)
            assertEquals("42P01", failure.sqlState)
            assertTrue(failure.cause is SQLException)
        }
    }

    @Test
    fun `a nonempty unmanaged schema is refused without baselining`() {
        database.execute("CREATE SCHEMA jpgmq")
        database.execute("CREATE TABLE jpgmq.existing_data (value text)")
        database.execute("INSERT INTO jpgmq.existing_data VALUES ('preserved')")

        val failure = assertThrows(IllegalStateException::class.java) { Jpgmq.initialize(database.dataSource()) }
        assertTrue(failure.cause is FlywayException)
        assertTrue("Nothing was changed" in failure.message!! && "empty" in failure.message!!, failure.message)

        assertEquals(listOf("preserved"), database.query("SELECT value FROM jpgmq.existing_data"))
        assertEquals(listOf("existing_data"), database.query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'jpgmq'",
        ))
    }

    @Test
    fun `a changed migration checksum fails validation without repair`() {
        val source = database.dataSource()
        Jpgmq.initialize(source)
        database.execute("UPDATE jpgmq.flyway_schema_history SET checksum = checksum + 1 WHERE version = '1'")
        val alteredHistory = history()

        val failure = assertThrows(IllegalStateException::class.java) { Jpgmq.initialize(source) }
        assertTrue(failure.cause is FlywayException)
        val message = failure.message!!
        assertTrue("Nothing was changed" in message && "version" in message, message)
        assertTrue("no upgrade from 0.1.0-alpha.1" in message && "empty jpgmq schema" in message, message)
        assertFalse(failure.message!!.contains("repair", ignoreCase = true))
        assertEquals(alteredHistory, history())

        database.execute("UPDATE jpgmq.flyway_schema_history SET checksum = checksum - 1 WHERE version = '1'")
        Jpgmq.initialize(source)
    }

    @Test
    fun `a failed SQL migration rolls back and can be retried`() {
        database.executeAsAdmin(
            """
            CREATE FUNCTION public.reject_schema() RETURNS event_trigger
            LANGUAGE plpgsql AS $$ BEGIN IF to_regclass('jpgmq.heads') IS NOT NULL THEN RAISE EXCEPTION 'test migration failure'; END IF; END $$
            """.trimIndent(),
        )
        database.executeAsAdmin(
            """
            CREATE EVENT TRIGGER reject_schema ON ddl_command_end
            WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION public.reject_schema()
            """.trimIndent(),
        )
        val source = database.dataSource()

        val failure = assertThrows(IllegalStateException::class.java) { Jpgmq.initialize(source) }
        assertTrue(failure.cause is FlywayException)
        assertTrue("Nothing was changed" in failure.message!!, failure.message)
        assertFalse("owner" in failure.message!! || "requestTimeout" in failure.message!!, failure.message)
        assertTrue(failure.message.orEmpty().contains("test migration failure"))
        assertEquals(listOf("0"), database.query(
            "SELECT count(*) FROM jpgmq.flyway_schema_history WHERE version = '1'",
        ))
        assertEquals(listOf("flyway_schema_history"), database.query(
            "SELECT tablename FROM pg_tables WHERE schemaname='jpgmq' ORDER BY tablename",
        ))
        assertEquals(listOf("0"), database.query(
            """
            SELECT count(*) FROM pg_namespace
            WHERE nspname = 'jpgmq' AND obj_description(oid, 'pg_namespace') IS NOT NULL
            """.trimIndent(),
        ))
        source.assertReleased()

        database.executeAsAdmin("DROP EVENT TRIGGER reject_schema")
        database.executeAsAdmin("DROP FUNCTION public.reject_schema()")
        Jpgmq.initialize(source)
        assertEquals(listOf("1"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `only the library timer suggests raising requestTimeout`(serverTimeout: Boolean) {
        val source = database.dataSource()
        Jpgmq.initialize(source)
        if (serverTimeout) database.executeAsAdmin("ALTER ROLE ${database.name} SET statement_timeout = '200ms'")
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK jpgmq.flyway_schema_history IN ACCESS EXCLUSIVE MODE") }
            val failure = assertThrows(IllegalStateException::class.java) {
                Jpgmq.initialize(source, if (serverTimeout) Duration.ofSeconds(5) else Duration.ofMillis(200))
            }
            val message = failure.message!!
            assertTrue("57014" in message, message)
            assertFalse("owner" in message, message)
            assertEquals(!serverTimeout, "increase requestTimeout" in message, message)
        }
    }

    @Test
    fun `authentication failure is reported and a subsequent initialization works`() {
        val source = database.dataSource(password = "incorrect-password")
        val failure = assertThrows(SQLException::class.java) { Jpgmq.initialize(source) }
        assertEquals("28P01", failure.sqlState)
        assertTrue("Nothing was changed" in failure.message!! && "connection" in failure.message!!, failure.message)
        assertTrue(failure.cause is SQLException)
        assertFalse(database.query("SELECT nspname FROM pg_namespace").contains("jpgmq"))
        Jpgmq.initialize(database.dataSource())
    }

    @Test
    fun `a LATIN1 database initializes and delivers its first message`() {
        TestDatabase(encoding = "LATIN1").use { latin ->
            val source = latin.dataSource()
            Jpgmq.initialize(source)
            assertEquals(listOf("LATIN1"), latin.query("SHOW server_encoding"))
            val topic = source.connection.use { Jpgmq.createTopic(it, TopicConfig("latin", 1)) }
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { p ->
                val receipt = p.publish(PublishRecord(topic, "k".toByteArray(), "hello".toByteArray()))
                assertEquals(0L, receipt.offset)
            }
            Consumer(source, ConsumerConfig("g") {
                automaticCleanup = false
                autoOffsetReset = AutoOffsetReset.EARLIEST
            }).use { c ->
                c.subscribe(topic)
                val batch = c.poll(java.time.Duration.ZERO)
                assertEquals(1, batch.size)
                assertEquals("hello", batch.single().value!!.toString(Charsets.UTF_8))
                c.commit(batch)
            }
            source.assertReleased()
        }
    }

    private fun initializeConcurrently(afterStart: () -> Unit = {}) {
        val workers = 8
        val start = CyclicBarrier(workers)
        val sources = List(workers) { database.dataSource() }
        val executor = Executors.newFixedThreadPool(workers)
        try {
            val futures = sources.map { source ->
                executor.submit(Callable {
                    start.await(15, TimeUnit.SECONDS)
                    Jpgmq.initialize(source)
                })
            }
            afterStart()
            futures.forEach { it.get(60, TimeUnit.SECONDS) }
        } finally {
            executor.shutdownNow()
            assertTrue(executor.awaitTermination(15, TimeUnit.SECONDS), "Initialization workers did not stop")
        }
        sources.forEach { it.assertReleased() }
    }

    private fun history(): List<String> = database.query(
        "SELECT row_to_json(h)::text FROM jpgmq.flyway_schema_history h ORDER BY installed_rank",
    )
}
