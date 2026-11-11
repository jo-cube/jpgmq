package jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

class MigrationV11IntegrationTest {
    @Test
    fun `populated bases retain tuples while V11 waits for writers and publishes valid partial indexes`() {
        TestDatabase().use { database ->
            val source = database.dataSource()
            migrate(source, "10")
            val topics = populate(source, database)
            val before = topics.map { snapshot(database, it) }
            val executor = Executors.newSingleThreadExecutor()
            try {
                source.connection.use { connection ->
                    connection.autoCommit = false
                    connection.createStatement().use { it.execute("LOCK TABLE jpgmq.compacted_${topics[0].id} IN ROW EXCLUSIVE MODE") }
                    val pid = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { rows -> rows.next(); rows.getInt(1) } }
                    val named = object : DataSource by source {
                        override fun getConnection(): Connection = source.connection.apply { createStatement().use { it.execute("SET application_name='v11-upgrade'") } }
                    }
                    val future = executor.submit { migrate(named, "11") }
                    await(database) { database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='v11-upgrade' AND $pid=ANY(pg_blocking_pids(pid))").single() != "0" }
                    assertEquals(listOf("1"), database.query("""
                        SELECT count(*) FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid
                        WHERE a.datname=current_database() AND a.application_name='v11-upgrade'
                          AND l.relation='jpgmq.compacted_${topics[0].id}'::regclass AND l.mode='ShareLock' AND NOT l.granted
                    """.trimIndent()))
                    // Base SELECT is compatible; library replay validation waits on earlier metadata DDL.
                    assertEquals(before[0], snapshot(database, topics[0]))
                    Publisher(source, topics[0]).publish(PublishRecord(byteArrayOf(9), byteArrayOf(9), partition=0))
                    connection.rollback()
                    future.get(10, TimeUnit.SECONDS)
                }
            } finally { executor.shutdownNow() }
            assertEquals(before, topics.map { snapshot(database, it) })
            for (topic in topics) {
                assertEquals(listOf("true:true:(value IS NULL)"), database.query("""
                    SELECT i.indisvalid||':'||i.indisready||':'||pg_get_expr(i.indpred,i.indrelid)
                    FROM pg_index i WHERE i.indexrelid='jpgmq.compacted_${topic.id}_tombstones'::regclass
                """.trimIndent()))
            }
        }
    }

    @Test
    fun `a later populated index failure rolls back earlier indexes metadata and function replacement before retry`() {
        TestDatabase().use { database ->
            val source = database.dataSource()
            migrate(source, "10")
            val topics = populate(source, database)
            val before = topics.map { snapshot(database, it) }
            val collision = "compacted_${topics[1].id}_tombstones"
            database.execute("CREATE TABLE jpgmq.$collision(id integer)")
            assertThrows(Exception::class.java) { migrate(source, "11") }
            assertEquals(listOf("false"), database.query("SELECT EXISTS(SELECT 1 FROM information_schema.columns WHERE table_schema='jpgmq' AND table_name='replay_floors' AND column_name='deletion_offset')::text"))
            assertEquals(listOf("false"), database.query("SELECT EXISTS(SELECT 1 FROM pg_indexes WHERE schemaname='jpgmq' AND indexname='compacted_${topics[0].id}_tombstones')::text"))
            assertEquals(listOf("10"), database.query("SELECT max(version::integer)::text FROM jpgmq.flyway_schema_history WHERE success"))
            assertEquals(before, topics.map { snapshot(database, it) })
            database.execute("DROP TABLE jpgmq.$collision")
            val started = System.nanoTime()
            migrate(source, "11")
            val millis = (System.nanoTime()-started)/1_000_000.0
            assertEquals(before, topics.map { snapshot(database, it) })
            assertEquals(listOf("0", "0"), database.query("SELECT deletion_offset::text FROM jpgmq.replay_floors ORDER BY topic_id"))
            val output = java.nio.file.Path.of("build/migration-v11")
            java.nio.file.Files.createDirectories(output)
            java.nio.file.Files.writeString(output.resolve("review.txt"), "2 bases x 80 rows (64 live, 16 tombstones), 256-byte values; retry migration_ms=$millis; tuple ctid/xmin/content unchanged; ordinary role; all indexes transactional\n")
        }
    }

    private fun populate(source: DataSource, database: TestDatabase): List<Topic> = List(2) { index ->
        val topic = transaction(source) { Jpgmq.createTopic(it, TopicConfig("base$index", 1, true, Duration.ofMillis(1))) }
        Publisher(source, topic).publish(List(80) { n -> PublishRecord(if(n<64)ByteArray(256){n.toByte()} else null,"k$n".toByteArray()) })
        transaction(source) { StorageWindows.provision(it,topic,1) }; transaction(source) { StorageWindows.activate(it,topic,1) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE state='sealed'")
        while(Compaction.compact(source,topic)!=null) { }
        topic
    }
    private fun snapshot(database: TestDatabase, topic: Topic) = database.query("SELECT record_offset||':'||ctid||':'||xmin::text||':'||encode(key,'hex')||':'||coalesce(encode(value,'hex'),'NULL') FROM jpgmq.compacted_${topic.id} ORDER BY record_offset")
    private fun migrate(source: DataSource, target: String) { Flyway.configure().dataSource(source).defaultSchema("jpgmq").schemas("jpgmq").locations("classpath:jpgmq/db/migration").target(target).load().migrate() }
    private fun <T> transaction(source: DataSource, action: (Connection)->T): T = source.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } } catch(error: Throwable) { connection.rollback(); throw error }
    }
    private fun await(database: TestDatabase, condition: ()->Boolean) {
        val deadline=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
        while(System.nanoTime()<deadline) { if(condition())return; Thread.yield() }
        fail<Unit>("Migration did not reach its expected lock wait in ${database.name}")
    }
}
