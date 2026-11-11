package jpgmq

import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.SQLException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test

// SQL design experiments only. These tables/protocol helpers are not a production compactor.
class CompactionDesignExperimentTest {
    private lateinit var database: TestDatabase
    private lateinit var source: BorrowedDataSource

    @BeforeEach
    fun initialize() {
        database = TestDatabase()
        source = database.dataSource()
        database.execute("""
            CREATE SCHEMA experiment;
            CREATE TABLE experiment.state (partition_id integer PRIMARY KEY, generation bigint NOT NULL, frontier bigint NOT NULL, floor bigint NOT NULL);
            INSERT INTO experiment.state SELECT p,0,10,0 FROM generate_series(0,3) p;
            CREATE TABLE experiment.base (
                partition_id integer NOT NULL, record_offset bigint NOT NULL, key bytea NOT NULL,
                key_hash bytea GENERATED ALWAYS AS (sha256(key)) STORED,
                value bytea, headers bytea NOT NULL DEFAULT decode('0100000000','hex'),
                appended_at timestamptz NOT NULL DEFAULT statement_timestamp(),
                born bigint NOT NULL, retired bigint, PRIMARY KEY(partition_id,record_offset),
                CHECK (retired IS NULL OR retired > born)
            ) WITH (fillfactor=80, autovacuum_enabled=false);
            CREATE INDEX base_key ON experiment.base(partition_id,key_hash);
            CREATE TABLE experiment.recent (
                partition_id integer NOT NULL, record_offset bigint NOT NULL, key bytea NOT NULL, value bytea,
                headers bytea NOT NULL DEFAULT decode('0100000000','hex'),
                appended_at timestamptz NOT NULL DEFAULT statement_timestamp(),
                PRIMARY KEY(partition_id,record_offset)
            );
            INSERT INTO experiment.base(partition_id,record_offset,key,value,born) VALUES
                (0,1,convert_to('a','UTF8'),convert_to('A','UTF8'),0),
                (0,4,convert_to('b','UTF8'),convert_to('B','UTF8'),0),
                (1,3,convert_to('a','UTF8'),convert_to('other-partition','UTF8'),0);
            INSERT INTO experiment.recent(partition_id,record_offset,key,value) VALUES
                (0,10,convert_to('a','UTF8'),NULL),
                (0,13,convert_to('c','UTF8'),convert_to('C','UTF8')),
                (0,17,convert_to('b','UTF8'),convert_to('B2','UTF8')),
                (0,22,convert_to('a','UTF8'),convert_to('A3','UTF8'));
        """.trimIndent())
    }

    @AfterEach
    fun cleanup() { if (::database.isInitialized) database.close() }

    @Test
    fun `committed future versions preserve the exact old replay view until atomic publication`() {
        database.execute("UPDATE experiment.recent SET headers=decode('0100000001000000017800000002ff00','hex'),appended_at=statement_timestamp()-interval '2 hours' WHERE partition_id=0 AND record_offset=17")
        val metadata = database.query("SELECT encode(headers,'hex')||':'||appended_at::text FROM experiment.recent WHERE partition_id=0 AND record_offset=17")
        val old = read()
        assertEquals(listOf("1:a:A", "4:b:B", "10:a:NULL", "13:c:C", "17:b:B2", "22:a:A3"), old)
        stageAll()
        assertEquals(metadata, database.query("SELECT encode(headers,'hex')||':'||appended_at::text FROM experiment.base WHERE partition_id=0 AND record_offset=17"))
        assertEquals(old, read())
        // Both common shortcuts are wrong while a build is committed but unpublished.
        assertEquals(listOf("10", "13", "17"), database.query("SELECT record_offset FROM experiment.base WHERE partition_id=0 AND retired IS NULL ORDER BY record_offset"))
        assertEquals(listOf("1", "4", "10", "13", "17"), database.query("SELECT record_offset FROM experiment.base WHERE partition_id=0 AND born<=1 ORDER BY record_offset"))
        source.connection.use { publication ->
            publication.autoCommit = false
            publish(publication)
            assertEquals(old, read())
            // Publishing unrelated recent records neither touches nor waits for base publication.
            database.execute("INSERT INTO experiment.recent(partition_id,record_offset,key,value) VALUES(0,23,convert_to('d','UTF8'),convert_to('D','UTF8'))")
            publication.commit()
        }
        assertEquals(listOf("10:a:NULL", "13:c:C", "17:b:B2", "22:a:A3", "23:d:D"), read())
        assertEquals(listOf("3:a:other-partition"), read(partition = 1))
    }

    @Test
    fun `staged delta merged in the publication transaction is also atomic but keeps all work uncommitted`() {
        val before = read()
        source.connection.use { merging ->
            merging.autoCommit = false
            sql(merging,"DELETE FROM experiment.base WHERE partition_id=0")
            sql(merging,"INSERT INTO experiment.base(partition_id,record_offset,key,value,headers,appended_at,born) SELECT partition_id,record_offset,key,value,headers,appended_at,0 FROM experiment.recent WHERE record_offset<20")
            sql(merging,"UPDATE experiment.state SET frontier=20")
            assertEquals(before, read())
            merging.rollback()
            assertEquals(before, read())
        }
        transaction { merging ->
            sql(merging,"DELETE FROM experiment.base WHERE partition_id=0")
            sql(merging,"INSERT INTO experiment.base(partition_id,record_offset,key,value,headers,appended_at,born) SELECT partition_id,record_offset,key,value,headers,appended_at,0 FROM experiment.recent WHERE record_offset<20")
            sql(merging,"UPDATE experiment.state SET frontier=20")
        }
        assertEquals(listOf("10:a:NULL","13:c:C","17:b:B2","22:a:A3"),read())
    }

    @Test
    fun `publication waits for a staging control lock while readers and append traffic proceed`() {
        val before = read()
        source.connection.use { staging ->
            staging.autoCommit = false
            sql(staging,"SELECT 1 FROM experiment.state WHERE partition_id=0 FOR UPDATE")
            for ((key,offset) in listOf("a" to 10L,"b" to 17L,"c" to 13L)) stage(staging,key,offset)
            Executors.newSingleThreadExecutor().use { workers ->
                val publication = workers.submit<Int> {
                    transaction { connection ->
                        sql(connection,"SET LOCAL application_name='design-publication'")
                        publish(connection)
                    }
                }
                try {
                    val blocker = scalar(staging,"SELECT pg_backend_pid()")
                    val deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
                    var blocked = false
                    while (System.nanoTime()<deadline) {
                        if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='design-publication' AND $blocker=ANY(pg_blocking_pids(pid))").single()!="0") { blocked=true;break }
                        Thread.yield()
                    }
                    assertTrue(blocked)
                    assertEquals(before, read())
                    database.execute("INSERT INTO experiment.recent(partition_id,record_offset,key,value) VALUES(0,23,convert_to('d','UTF8'),convert_to('D','UTF8'))")
                    staging.commit()
                    assertEquals(4,publication.get(10,TimeUnit.SECONDS))
                } finally { staging.rollback() }
            }
        }
        assertEquals(listOf("10:a:NULL","13:c:C","17:b:B2","22:a:A3","23:d:D"),read())
    }

    @Test
    fun `older raw window detach can drain a source transaction without a cross window metadata cycle`() {
        Jpgmq.initialize(source)
        val topic = transaction { Jpgmq.createTopic(it, TopicConfig("lock-proof", 1, retention = java.time.Duration.ofHours(1))) }
        val publisher = Publisher(source, topic)
        publisher.publish(PublishRecord(byteArrayOf(1)))
        transaction { StorageWindows.provision(it, topic, 1) }
        transaction { StorageWindows.activate(it, topic, 1) }
        publisher.publish(PublishRecord(byteArrayOf(2)))
        transaction { StorageWindows.provision(it, topic, 2) }
        transaction { StorageWindows.activate(it, topic, 2) }
        database.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND window_id=0")
        source.connection.use { applying ->
            applying.autoCommit = false
            sql(applying,"SELECT 1 FROM jpgmq.storage_windows WHERE topic_id=${topic.id} AND window_id=1 FOR UPDATE")
            query(applying,"SELECT count(*) FROM jpgmq.topic_${topic.id} WHERE window_id=1")
            val named = object : javax.sql.DataSource by source {
                override fun getConnection(): Connection = source.connection.apply { sql(this,"SET application_name='design-old-window'") }
            }
            Executors.newSingleThreadExecutor().use { workers ->
                val cleanup = workers.submit<Boolean> { Retention.reclaim(named,topic) }
                try {
                    val blocker = scalar(applying,"SELECT pg_backend_pid()")
                    val deadline = System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
                    var blocked = false
                    while (System.nanoTime()<deadline) {
                        if (database.query("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='design-old-window' AND $blocker=ANY(pg_blocking_pids(pid))").single()!="0") { blocked=true;break }
                        Thread.yield()
                    }
                    assertTrue(blocked)
                    assertEquals(listOf("t"),database.query("SELECT inhdetachpending FROM pg_inherits WHERE inhrelid='jpgmq.topic_${topic.id}_w0'::regclass"))
                    // Publishing must touch only its source window, never the older guard row.
                    assertEquals(1,applying.createStatement().use { it.executeUpdate("UPDATE jpgmq.storage_windows SET sealed_at=sealed_at WHERE topic_id=${topic.id} AND window_id=1") })
                    applying.commit()
                    assertTrue(cleanup.get(10,TimeUnit.SECONDS))
                } finally { applying.rollback() }
            }
        }
    }

    @Test
    fun `one statement snapshot sees old versions even after publication and garbage collection commit`() {
        source.connection.use { oldReader ->
            oldReader.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ // Holds a test snapshot, not the proposed polling isolation.
            oldReader.autoCommit = false
            val before = read(oldReader)
            stageAll()
            transaction { publish(it) }
            collect()
            assertEquals(before, read(oldReader))
            assertEquals(listOf("10:a:NULL", "13:c:C", "17:b:B2", "22:a:A3"), read())
            oldReader.rollback()
        }
    }

    @Test
    fun `bounded uninterrupted cursors cross publication with sparse offsets and no duplicate record`() {
        val first = read(offset = 0, limit = 3)
        assertEquals(listOf("1:a:A", "4:b:B", "10:a:NULL"), first)
        stageAll()
        transaction { publish(it) }
        collect()
        val second = read(offset = 11, limit = 2)
        val third = read(offset = 18, limit = 2)
        val all = first + second + third
        assertEquals(listOf(1L,4L,10L,13L,17L,22L), all.map { it.substringBefore(':').toLong() })
        assertEquals(mapOf("a" to "A3", "b" to "B2", "c" to "C"), fold(all))
        assertTrue(read(offset = 23).isEmpty())
    }

    @Test
    fun `interrupted staging resumes the same generation and publication rollback leaves the old view intact`() {
        val old = read()
        transaction { stage(it, "a", 10) }
        source.connection.use { interrupted ->
            interrupted.autoCommit = false
            stage(interrupted, "b", 17)
            val pid = scalar(interrupted, "SELECT pg_backend_pid()")
            database.execute("SELECT pg_terminate_backend($pid)")
            assertThrows(SQLException::class.java) { interrupted.commit() }
        }
        assertEquals(old, read())
        stageAll() // Repeating the same staged offsets is checked, not assigned new offsets.
        source.connection.use { publication ->
            publication.autoCommit = false
            publish(publication)
            publication.rollback()
        }
        assertEquals(old, read())
        source.connection.use { publication ->
            publication.autoCommit = false
            publish(publication)
            database.execute("SELECT pg_terminate_backend(${scalar(publication, "SELECT pg_backend_pid()")})")
            assertThrows(SQLException::class.java) { publication.commit() }
        }
        assertEquals(old, read())
        assertEquals(4, transaction { publish(it) })
        assertEquals(0, transaction { publish(it) })
        val published = read()
        collect()
        collect()
        assertEquals(published, read())
        assertEquals(listOf("3"), database.query("SELECT count(*) FROM experiment.base WHERE partition_id=0"))
    }

    @Test
    fun `prepublication physical deletion breaks old readers and is forbidden`() {
        val before = read()
        stageAll()
        database.execute("DELETE FROM experiment.base WHERE retired=1")
        assertNotEquals(before, read()) // Explicit counterexample: future validity tags do not permit early GC.
    }

    @Test
    fun `expired deletion history needs a bootstrap from empty state even when a cursor is otherwise valid`() {
        // A live value at offset 1 must survive even though a different key's deletion floor is 11.
        database.execute("""
            DELETE FROM experiment.recent;
            DELETE FROM experiment.base WHERE partition_id=0 AND record_offset=4;
            INSERT INTO experiment.base(partition_id,record_offset,key,value,born) VALUES(0,10,convert_to('gone','UTF8'),NULL,0);
            UPDATE experiment.state SET frontier=20 WHERE partition_id=0;
        """.trimIndent())
        assertEquals(listOf("1:a:A", "10:gone:NULL"), read())
        assertEquals(mapOf("a" to "A"), fold(read()))
        source.connection.use { publication ->
            publication.autoCommit = false
            sql(publication, "DELETE FROM experiment.base WHERE partition_id=0 AND record_offset=10")
            sql(publication, "UPDATE experiment.state SET floor=11 WHERE partition_id=0")
            assertEquals(listOf("0"), database.query("SELECT floor FROM experiment.state WHERE partition_id=0"))
            assertEquals(listOf("1:a:A", "10:gone:NULL"), read())
            publication.commit()
        }
        assertTrue(read(offset = 11).isEmpty()) // Valid resume position, insufficient to rebuild empty application state.
        val fresh = fold(read(offset = 0))
        assertEquals(mapOf("a" to "A"), fresh)
        val staleApplication = mutableMapOf("gone" to "stale-value")
        staleApplication.putAll(fresh)
        assertTrue(staleApplication.containsKey("gone")) // Reset without clearing materialized state is unsafe.
        assertFalse(validResume(cursor = 0, bootstrapFloor = null))
        assertTrue(validResume(cursor = 0, bootstrapFloor = 11))
        assertTrue(validResume(cursor = 11, bootstrapFloor = null))
        database.execute("UPDATE experiment.state SET floor=12 WHERE partition_id=0")
        assertFalse(validResume(cursor = 0, bootstrapFloor = 11))
        assertTrue(validResume(cursor = 12, bootstrapFloor = null))
    }

    @Test
    fun `binary key digest lookups require exact equality and support keys too large for a btree key`() {
        val key = source.connection.use { connection ->
            connection.createStatement().use { statement ->
                statement.executeQuery("SELECT decode(string_agg(md5(i::text),'' ORDER BY i),'hex') FROM generate_series(1,1024)i").use { rows -> check(rows.next()); rows.getBytes(1) }
            }
        }
        assertEquals(16384, key.size)
        database.execute("CREATE TABLE experiment.wide (key bytea PRIMARY KEY)")
        source.connection.use { connection ->
            connection.prepareStatement("INSERT INTO experiment.wide VALUES(?)").use { statement ->
                statement.setBytes(1, key)
                assertEquals("54000", assertThrows(SQLException::class.java) { statement.executeUpdate() }.sqlState)
            }
            connection.prepareStatement("INSERT INTO experiment.base(partition_id,record_offset,key,value,born) VALUES(0,5,?,decode('01','hex'),0)").use {
                it.setBytes(1, key); assertEquals(1, it.executeUpdate())
            }
            connection.prepareStatement("SELECT record_offset FROM experiment.base WHERE partition_id=0 AND key_hash=sha256(?) AND key=?").use {
                it.setBytes(1, key); it.setBytes(2, key)
                it.executeQuery().use { rows -> assertTrue(rows.next()); assertEquals(5L, rows.getLong(1)); assertFalse(rows.next()) }
            }
        }
        // Force a digest collision in a separate test table; the proposed generated digest is not unique.
        database.execute("""
            CREATE TABLE experiment.collision (key bytea NOT NULL, digest bytea NOT NULL, value text NOT NULL);
            CREATE INDEX collision_digest ON experiment.collision(digest);
            INSERT INTO experiment.collision VALUES (decode('01','hex'),decode('ff','hex'),'one'),(decode('02','hex'),decode('ff','hex'),'two');
            UPDATE experiment.collision SET value='changed' WHERE digest=decode('ff','hex') AND key=decode('01','hex')
        """.trimIndent())
        assertEquals(listOf("changed", "two"), database.query("SELECT value FROM experiment.collision ORDER BY key"))
    }

    @Test
    fun `incremental storage costs compare changed versions with atomic merge and full copying`() {
        val directory = Path.of("build/experiments/compaction")
        Files.createDirectories(directory)
        val plans = StringBuilder()
        Files.newBufferedWriter(directory.resolve("costs.csv")).use { csv ->
            csv.appendLine("keys,changes,trial,approach,phase,ms,wal_bytes,relation_bytes,inserted,updated,hot_updated,deleted,dead_estimate")
            for (changes in listOf(100,1000,50000)) for (trial in 1..3) {
                database.execute("""
                    TRUNCATE experiment.base,experiment.recent;
                    UPDATE experiment.state SET generation=0,frontier=25000,floor=0;
                    INSERT INTO experiment.base(partition_id,record_offset,key,value,born)
                    SELECT i%4,(i-1)/4,int8send(i::bigint),decode(repeat(md5(i::text),16),'hex'),0 FROM generate_series(1,100000)i;
                    DROP TABLE IF EXISTS experiment.delta,experiment.journal,experiment.merge_base,experiment.full_base;
                    CREATE TABLE experiment.delta (partition_id integer,record_offset bigint,key bytea,key_hash bytea,value bytea);
                    INSERT INTO experiment.delta
                    SELECT i%4,25000+(i-1)/4,k,sha256(k),CASE WHEN $changes=50000 AND i>25000 AND i<=37500 THEN NULL ELSE decode(repeat(md5(('new'||i)::text),16),'hex') END
                    FROM generate_series(1,$changes)i CROSS JOIN LATERAL (SELECT int8send((CASE WHEN $changes=50000 AND i>37500 THEN 100000+i ELSE ((i-1)*1009)%100000+1 END)::bigint)k)key;
                    CREATE TABLE experiment.journal (partition_id integer, record_offset bigint, old_offset bigint, PRIMARY KEY(partition_id,record_offset));
                    CREATE TABLE experiment.merge_base (LIKE experiment.base INCLUDING ALL) WITH (fillfactor=80,autovacuum_enabled=false);
                    INSERT INTO experiment.merge_base(partition_id,record_offset,key,value,headers,appended_at,born,retired)
                      SELECT partition_id,record_offset,key,value,headers,appended_at,born,retired FROM experiment.base;
                    ANALYZE experiment.base; ANALYZE experiment.merge_base; ANALYZE experiment.delta;
                """.trimIndent())
                database.executeAsAdmin("SELECT pg_stat_reset_single_table_counters('experiment.base'::regclass); SELECT pg_stat_reset_single_table_counters('experiment.merge_base'::regclass)")
                source.connection.use { observer -> source.connection.use { writer ->
                    fun measure(approach: String, phase: String, table: String, statements: List<String>) {
                        val before = query(observer, "SELECT pg_current_wal_insert_lsn()::text").single()
                        val vacuum = phase == "vacuum"
                        writer.autoCommit = vacuum
                        val start = System.nanoTime()
                        for (statement in statements) {
                            if (vacuum) sql(writer, statement) else {
                                val plan = query(writer, "EXPLAIN (ANALYZE, BUFFERS, WAL) $statement").joinToString("\n")
                                if (trial == 1) plans.appendLine("\nchanges=$changes approach=$approach phase=$phase\n$plan")
                            }
                        }
                        if (!vacuum) writer.commit()
                        val millis = (System.nanoTime()-start)/1e6
                        writer.autoCommit = true
                        query(writer, "SELECT pg_stat_force_next_flush()")
                        query(observer, "SELECT pg_stat_clear_snapshot()")
                        val wal = query(observer, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$before'::pg_lsn)").single()
                        val size = query(observer, "SELECT pg_total_relation_size('experiment.$table')").single()
                        val stats = query(observer, "SELECT n_tup_ins||','||n_tup_upd||','||n_tup_hot_upd||','||n_tup_del||','||n_dead_tup FROM pg_stat_user_tables WHERE schemaname='experiment' AND relname='$table'").single()
                        csv.appendLine("100000,$changes,$trial,$approach,$phase,$millis,$wal,$size,$stats")
                        csv.flush()
                    }
                    measure("versions","stage","base",listOf(
                        "INSERT INTO experiment.journal SELECT d.partition_id,d.record_offset,b.record_offset FROM experiment.delta d LEFT JOIN experiment.base b ON b.partition_id=d.partition_id AND b.key_hash=d.key_hash AND b.key=d.key AND b.born<=0 AND (b.retired IS NULL OR b.retired>0)",
                        "UPDATE experiment.base b SET retired=1 FROM experiment.journal j WHERE b.partition_id=j.partition_id AND b.record_offset=j.old_offset",
                        "INSERT INTO experiment.base(partition_id,record_offset,key,value,born) SELECT partition_id,record_offset,key,value,1 FROM experiment.delta",
                    ))
                    val expected = 100000L + if (changes==50000) 12500 else 0
                    assertEquals(100000, scalar(observer, "SELECT count(*) FROM experiment.base WHERE born<=0 AND (retired IS NULL OR retired>0)"))
                    measure("versions","publish","base",listOf("UPDATE experiment.state SET generation=1,frontier=${25000+changes/4}"))
                    assertEquals(expected, query(observer,"SELECT count(*) FROM experiment.base WHERE born<=1 AND (retired IS NULL OR retired>1)").single().toLong())
                    if (trial==1) plans.appendLine("\nread before GC changes=$changes\n"+query(observer,"EXPLAIN (ANALYZE,BUFFERS) ${viewSql(0,0,32)}").joinToString("\n"))
                    measure("versions","gc","base",listOf("DELETE FROM experiment.base b USING experiment.journal j WHERE b.partition_id=j.partition_id AND b.record_offset=j.old_offset"))
                    measure("versions","vacuum","base",listOf("VACUUM (ANALYZE) experiment.base"))
                    if (trial==1) plans.appendLine("\nread after GC/vacuum changes=$changes\n"+query(observer,"EXPLAIN (ANALYZE,BUFFERS) ${viewSql(0,0,32)}").joinToString("\n"))
                    measure("merge","publish","merge_base",listOf(
                        "DELETE FROM experiment.merge_base b USING experiment.delta d WHERE b.partition_id=d.partition_id AND b.key_hash=d.key_hash AND b.key=d.key",
                        "INSERT INTO experiment.merge_base(partition_id,record_offset,key,value,born) SELECT partition_id,record_offset,key,value,1 FROM experiment.delta",
                    ))
                    measure("merge","vacuum","merge_base",listOf("VACUUM (ANALYZE) experiment.merge_base"))
                    database.execute("CREATE TABLE experiment.full_base (LIKE experiment.base INCLUDING ALL) WITH (fillfactor=80,autovacuum_enabled=false)")
                    measure("copy","build","full_base",listOf("""
                        INSERT INTO experiment.full_base(partition_id,record_offset,key,value,headers,appended_at,born,retired)
                        SELECT b.partition_id,b.record_offset,b.key,b.value,b.headers,b.appended_at,b.born,b.retired FROM experiment.base b
                        WHERE b.born=0 AND NOT EXISTS(SELECT 1 FROM experiment.delta d WHERE d.partition_id=b.partition_id AND d.key_hash=b.key_hash AND d.key=b.key)
                        UNION ALL SELECT partition_id,record_offset,key,value,decode('0100000000','hex'),statement_timestamp(),1,NULL FROM experiment.delta
                    """.trimIndent()))
                    assertEquals(expected, query(observer,"SELECT count(*) FROM experiment.merge_base").single().toLong())
                    assertEquals(expected, query(observer,"SELECT count(*) FROM experiment.full_base").single().toLong())
                } }
            }
        }
        Files.writeString(directory.resolve("plans.txt"),plans.toString())
    }

    private fun stageAll() { for ((key,offset) in listOf("a" to 10L,"b" to 17L,"c" to 13L)) transaction { stage(it,key,offset) } }
    private fun stage(connection: Connection, key: String, offset: Long) {
        connection.prepareStatement("UPDATE experiment.base SET retired=1 WHERE partition_id=0 AND key=convert_to(?,'UTF8') AND born=0").use { it.setString(1,key);it.executeUpdate() }
        connection.prepareStatement("INSERT INTO experiment.base(partition_id,record_offset,key,value,headers,appended_at,born) SELECT partition_id,record_offset,key,value,headers,appended_at,1 FROM experiment.recent WHERE partition_id=0 AND record_offset=? ON CONFLICT(partition_id,record_offset) DO NOTHING").use { it.setLong(1,offset);it.executeUpdate() }
        assertEquals(1, scalar(connection,"SELECT count(*) FROM experiment.base b JOIN experiment.recent r USING(partition_id,record_offset) WHERE b.partition_id=0 AND b.record_offset=$offset AND b.key=r.key AND b.value IS NOT DISTINCT FROM r.value AND b.born=1"))
    }
    private fun publish(connection: Connection): Int = connection.createStatement().use { it.executeUpdate("UPDATE experiment.state SET generation=1,frontier=20 WHERE generation=0") }
    private fun collect() = database.execute("DELETE FROM experiment.base WHERE retired=1; DELETE FROM experiment.recent WHERE record_offset<20")
    private fun validResume(cursor: Long, bootstrapFloor: Long?): Boolean = database.query("SELECT ($cursor>=floor OR ${bootstrapFloor ?: "NULL"}::bigint=floor) IS TRUE FROM experiment.state WHERE partition_id=0").single()=="t"
    private fun read(partition: Int=0,offset: Long=0,limit: Int=100): List<String> = source.connection.use { read(it,partition,offset,limit) }
    private fun read(connection: Connection, partition: Int=0,offset: Long=0,limit: Int=100): List<String> =
        query(connection,viewSql(partition,offset,limit)).map { row ->
            val (position,key,value) = row.split(':',limit=3)
            fun decoded(hex: String) = String(java.util.HexFormat.of().parseHex(hex), Charsets.UTF_8)
            "$position:${decoded(key)}:${if(value=="NULL") "NULL" else decoded(value)}"
        }
    private fun viewSql(partition: Int,offset: Long,limit: Int) = """
        WITH s AS MATERIALIZED (SELECT generation,frontier FROM experiment.state WHERE partition_id=$partition),
        base_prefix AS MATERIALIZED (
            SELECT b.* FROM s CROSS JOIN LATERAL (
                SELECT record_offset,key,value FROM experiment.base
                WHERE partition_id=$partition AND record_offset >= $offset AND record_offset<s.frontier
                  AND born<=s.generation AND (retired IS NULL OR retired>s.generation)
                ORDER BY record_offset LIMIT $limit
            ) b
        ), recent_prefix AS MATERIALIZED (
            SELECT r.* FROM s CROSS JOIN LATERAL (
                SELECT record_offset,key,value FROM experiment.recent
                WHERE partition_id=$partition AND record_offset>=greatest($offset,s.frontier)
                ORDER BY record_offset LIMIT $limit
            ) r
        ), records AS (
            SELECT * FROM base_prefix UNION ALL SELECT * FROM recent_prefix
        ) SELECT record_offset||':'||encode(key,'hex')||':'||coalesce(encode(value,'hex'),'NULL')
          FROM records ORDER BY record_offset LIMIT $limit
    """.trimIndent()
    private fun fold(records: List<String>): Map<String,String> = buildMap {
        for (record in records) {
            val (_,key,value)=record.split(':',limit=3)
            if (value=="NULL") remove(key) else put(key,value)
        }
    }
    private fun <T> transaction(action: (Connection) -> T): T = source.connection.use { connection ->
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } }
        catch (error: Throwable) {
            try { connection.rollback() } catch (rollback: Throwable) { error.addSuppressed(rollback) }
            throw error
        }
    }
    private fun sql(connection: Connection, sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection, sql: String): List<String> = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> buildList { while (rows.next()) add(rows.getString(1)) } }
    }
    private fun scalar(connection: Connection, sql: String) = query(connection, sql).single().toInt()
}
