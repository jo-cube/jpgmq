package jpgmq

import org.flywaydb.core.Flyway
import org.flywaydb.core.api.FlywayException
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.RepeatedTest
import org.junit.jupiter.api.Test
import java.sql.SQLException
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

        assertEquals(listOf("compaction_candidates", "compaction_frontiers", "compaction_state", "consumer_groups", "flyway_schema_history", "group_assignments", "group_members", "maintenance_topics", "partition_offsets", "replay_floors", "storage_windows", "topics", "window_partition_ends"), database.query(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'jpgmq' ORDER BY tablename",
        ))
        assertEquals(listOf("Managed by jpgmq"), database.query(
            "SELECT obj_description('jpgmq'::regnamespace)",
        ))
        assertEquals(listOf("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"), database.query(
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

    @RepeatedTest(3)
    fun `independent data sources initialize a fresh database concurrently`() {
        initializeConcurrently()
        assertEquals(listOf("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"), database.query(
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
        assertEquals(listOf("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"), database.query(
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
        assertEquals(listOf("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
    }

    @Test
    fun `upgrading an initialized V1 database preserves its history`() {
        Flyway.configure().dataSource(database.dataSource()).defaultSchema("jpgmq").schemas("jpgmq")
            .locations("classpath:jpgmq/db/migration").target("1").load().migrate()
        val before = history().filter { it.contains("V1__initialize_schema.sql") }
        assertEquals(1, before.size)

        Jpgmq.initialize(database.dataSource())

        assertEquals(before, history().filter { it.contains("V1__initialize_schema.sql") })
        assertEquals(listOf("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
    }

    @Test
    fun `V3 provisions storage for an existing V2 topic without resetting offsets`() {
        val source = database.dataSource()
        Flyway.configure().dataSource(source).defaultSchema("jpgmq").schemas("jpgmq")
            .locations("classpath:jpgmq/db/migration").target("2").load().migrate()
        val topic = source.connection.use { connection ->
            connection.autoCommit = false
            Jpgmq.createTopic(connection, TopicConfig("legacy", 2, compacted = true)).also {
                Jpgmq.reserveOffsets(connection, mapOf(TopicPartition(it.id, 0) to 2))
                connection.commit()
            }
        }
        val oldHistory = history()
        Jpgmq.initialize(source)
        assertEquals(oldHistory, history().take(oldHistory.size))
        assertEquals(2L, Publisher(source, topic).publish(PublishRecord(null, byteArrayOf(), partition = 0)).offset)
        assertEquals(listOf("2"), database.query("SELECT record_offset FROM jpgmq.topic_${topic.id}"))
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
    fun `a nonempty unmanaged schema is refused without baselining`() {
        database.execute("CREATE SCHEMA jpgmq")
        database.execute("CREATE TABLE jpgmq.existing_data (value text)")
        database.execute("INSERT INTO jpgmq.existing_data VALUES ('preserved')")

        assertThrows(FlywayException::class.java) { Jpgmq.initialize(database.dataSource()) }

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

        assertThrows(FlywayException::class.java) { Jpgmq.initialize(source) }
        assertEquals(alteredHistory, history())

        database.execute("UPDATE jpgmq.flyway_schema_history SET checksum = checksum - 1 WHERE version = '1'")
        Jpgmq.initialize(source)
    }

    @Test
    fun `a failed SQL migration rolls back and can be retried`() {
        database.executeAsAdmin(
            """
            CREATE FUNCTION public.reject_comment() RETURNS event_trigger
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test migration failure'; END $$
            """.trimIndent(),
        )
        database.executeAsAdmin(
            """
            CREATE EVENT TRIGGER reject_comment ON ddl_command_end
            WHEN TAG IN ('COMMENT') EXECUTE FUNCTION public.reject_comment()
            """.trimIndent(),
        )
        val source = database.dataSource()

        val failure = assertThrows(FlywayException::class.java) { Jpgmq.initialize(source) }
        assertTrue(failure.message.orEmpty().contains("test migration failure"))
        assertEquals(listOf("0"), database.query(
            "SELECT count(*) FROM jpgmq.flyway_schema_history WHERE version = '1'",
        ))
        assertEquals(listOf("0"), database.query(
            """
            SELECT count(*) FROM pg_namespace
            WHERE nspname = 'jpgmq' AND obj_description(oid, 'pg_namespace') IS NOT NULL
            """.trimIndent(),
        ))
        source.assertReleased()

        database.executeAsAdmin("DROP EVENT TRIGGER reject_comment")
        database.executeAsAdmin("DROP FUNCTION public.reject_comment()")
        Jpgmq.initialize(source)
        assertEquals(listOf("1", "2", "3", "4", "5", "6", "7", "8", "9", "10", "11", "12"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
    }

    @Test
    fun `authentication failure is reported and a subsequent initialization works`() {
        val source = database.dataSource(password = "incorrect-password")
        val failure = assertThrows(SQLException::class.java) { Jpgmq.initialize(source) }
        assertEquals("28P01", failure.sqlState)
        assertFalse(database.query("SELECT nspname FROM pg_namespace").contains("jpgmq"))
        Jpgmq.initialize(database.dataSource())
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
