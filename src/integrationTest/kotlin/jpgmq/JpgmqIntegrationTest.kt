package jpgmq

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
        assertEquals(listOf("1", "2"), database.query(
            "SELECT version FROM jpgmq.flyway_schema_history WHERE type = 'SQL' AND success ORDER BY installed_rank",
        ))
        assertEquals(listOf(database.name), database.query(
            "SELECT pg_get_userbyid(nspowner) FROM pg_namespace WHERE nspname = 'jpgmq'",
        ))
        source.assertReleased()
    }

    @Test
    fun `topic creation establishes final storage indexes and coordination metadata as an ordinary owner`() {
        val source = database.dataSource()
        Jpgmq.initialize(source)
        assertEquals(listOf("false:false:false:false:false"), database.query("""
            SELECT rolsuper||':'||rolcreatedb||':'||rolcreaterole||':'||rolreplication||':'||rolbypassrls
            FROM pg_roles WHERE rolname=current_user
        """.trimIndent()))
        assertEquals(listOf("plpgsql"), database.query("SELECT extname FROM pg_extension ORDER BY extname"))
        val topics = source.connection.use { connection ->
            connection.autoCommit = false
            listOf(false, true).map { compacted ->
                Jpgmq.createTopic(connection, TopicConfig("topic-$compacted", 2, compacted))
            }.also { connection.commit() }
        }
        assertEquals(listOf("0:0:0", "0:0:1", "0:0:0", "0:0:1"), database.query("""
            SELECT p.next_offset||':'||f.deletion_offset||':'||p.partition_id
            FROM jpgmq.partition_offsets p JOIN jpgmq.replay_floors f USING(topic_id,partition_id)
            ORDER BY p.topic_id,p.partition_id
        """.trimIndent()))
        assertEquals(listOf("2"), database.query("SELECT count(*) FROM jpgmq.compaction_frontiers"))
        assertEquals(listOf("idle:0"), database.query("SELECT status||':'||job_id FROM jpgmq.compaction_state"))
        assertEquals(listOf("0:true:0", "0:true:0"), database.query("""
            SELECT generation||':'||(owner_id IS NULL)||':'||partition_cursor FROM jpgmq.maintenance_topics ORDER BY topic_id
        """.trimIndent()))
        assertEquals(listOf("active:true:true", "active:true:true"), database.query("""
            SELECT state||':'||(activated_at IS NOT NULL)||':'||(sealed_at IS NULL)
            FROM jpgmq.storage_windows ORDER BY topic_id
        """.trimIndent()))
        assertEquals(listOf("true:true"), database.query("""
            SELECT condeferrable||':'||condeferred FROM pg_constraint
            WHERE conrelid='jpgmq.topics'::regclass AND conname='topics_active_window_fkey'
        """.trimIndent()))
        val compacted = topics.last()
        assertEquals(listOf("3"), database.query("SELECT count(*) FROM pg_indexes WHERE schemaname='jpgmq' AND tablename='compacted_${compacted.id}'"))
        assertTrue(database.query("SELECT indexdef FROM pg_indexes WHERE schemaname='jpgmq' AND indexname='compacted_${compacted.id}_tombstones'")
            .single().contains("(partition_id, appended_at, record_offset) WHERE (value IS NULL)"))
        assertEquals(listOf("0"), database.query("""
            SELECT count(*) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
            WHERE n.nspname='jpgmq' AND pg_get_userbyid(c.relowner)<>current_user
        """.trimIndent()))
        // Bootstrap validity must be finite and belong only to unfinished partitions.
        source.connection.use { connection ->
            connection.autoCommit = false
            ConsumerGroups.create(connection, compacted, GroupConfig("constraints"))
            connection.commit()
        }
        database.execute("UPDATE jpgmq.group_assignments SET next_offset=0,bootstrap_target=0")
        assertEquals("23514", assertThrows(SQLException::class.java) {
            database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until='infinity'")
        }.sqlState)
        database.execute("UPDATE jpgmq.group_assignments SET bootstrap_complete=true")
        assertEquals("23514", assertThrows(SQLException::class.java) {
            database.execute("UPDATE jpgmq.group_assignments SET bootstrap_valid_until=clock_timestamp()")
        }.sqlState)
        topics.forEach { topic ->
            assertEquals(0L, Publisher(source, topic).publish(PublishRecord(byteArrayOf(1), byteArrayOf(2), partition = 0)).offset)
            PartitionReader(source, topic).use { assertEquals(0L, it.read(0, 0).records.single().offset) }
        }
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
        assertEquals(listOf("1", "2"), database.query(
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
        assertEquals(listOf("1", "2"), database.query(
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
        assertEquals(listOf("1", "2"), database.query(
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
            CREATE FUNCTION public.reject_schema() RETURNS event_trigger
            LANGUAGE plpgsql AS $$ BEGIN RAISE EXCEPTION 'test migration failure'; END $$
            """.trimIndent(),
        )
        database.executeAsAdmin(
            """
            CREATE EVENT TRIGGER reject_schema ON ddl_command_end
            WHEN TAG IN ('CREATE TRIGGER') EXECUTE FUNCTION public.reject_schema()
            """.trimIndent(),
        )
        val source = database.dataSource()

        val failure = assertThrows(FlywayException::class.java) { Jpgmq.initialize(source) }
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
        assertEquals(listOf("1", "2"), database.query(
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
