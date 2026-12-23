package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.sql.SQLTransientConnectionException
import java.time.Duration
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class CompactionTrafficTest : StorageFixture() {
    private val confirmed = ConcurrentHashMap<String, String>()

    // An independent append-only journal also covers commits whose replies got lost.
    private fun journal(topics: List<Topic>) {
        db.execute("""
            CREATE TABLE history(t bigint,p int,n bigint,k bytea,v bytea,PRIMARY KEY(t,p,n));
            CREATE FUNCTION copy_input() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                INSERT INTO history
                SELECT TG_ARGV[0]::bigint, NEW.partition_id, NEW.base_offset+i-1, k, v
                FROM unnest(NEW.keys,NEW.vals) WITH ORDINALITY r(k,v,i);
                RETURN NEW;
            END $$;
        """)
        for (t in topics) db.execute("""
            CREATE TRIGGER journal AFTER INSERT ON jpgmq.log_${t.id}
            FOR EACH ROW EXECUTE FUNCTION copy_input('${t.id}')
        """)
    }

    private fun recount(t: Topic) = """
        WITH b AS (
            SELECT partition_id p, next_offset head, compacted_to f, forgotten_to h, expired_to d, live_keys
            FROM jpgmq.floors JOIN jpgmq.heads USING (topic_id,partition_id) WHERE topic_id=${t.id}
        ), prefix AS (
            SELECT DISTINCT ON (p,k) p,n,k,v FROM history JOIN b USING(p)
            WHERE t=${t.id} AND n<f ORDER BY p,k,n DESC
        ), want AS (
            SELECT p,n,k,v FROM prefix JOIN b USING(p) WHERE n>=d AND (v IS NOT NULL OR n>=h)
            UNION ALL SELECT p,n,k,v FROM history JOIN b USING(p) WHERE t=${t.id} AND n>=f
        ), actual AS (
            SELECT partition_id p,record_offset n,key k,value v FROM jpgmq.latest_${t.id}
            UNION ALL SELECT p,base_offset+i-1,k,v FROM jpgmq.log_${t.id} JOIN b ON partition_id=p,
                unnest(keys,vals) WITH ORDINALITY r(k,v,i) WHERE base_offset>=f
        )
        SELECT p FROM b WHERE head<f OR head<>(SELECT count(*) FROM history WHERE t=${t.id} AND p=b.p)
            OR live_keys<>(SELECT count(*) FROM jpgmq.latest_${t.id} WHERE partition_id=b.p)
            OR EXISTS (SELECT FROM jpgmq.latest_${t.id} WHERE partition_id=b.p AND record_offset>=b.f)
        UNION ALL SELECT p FROM (TABLE want EXCEPT ALL TABLE actual) missing
        UNION ALL SELECT p FROM (TABLE actual EXCEPT ALL TABLE want) extra
    """

    private fun checkSnapshot(topics: List<Topic>) {
        source.transaction { c ->
            c.createStatement().use { s ->
                // Take read locks before the snapshot because TRUNCATE is not MVCC safe.
                s.execute("LOCK TABLE " + topics.joinToString { "jpgmq.log_${it.id}" } + " IN ACCESS SHARE MODE")
                val sql = topics.joinToString(" UNION ALL ") { "(${recount(it)})" }
                s.executeQuery(sql).use { assertFalse(it.next()) }
            }
        }
    }

    @Test fun `recount both policies throughout competing publishes and cleanup with lost replies and kills`() {
        val topics = listOf(CleanupPolicy.COMPACT, CleanupPolicy.COMPACT_DELETE).map {
            create(TopicConfig(it.name, 3) {
                cleanupPolicy = it
                minCompactionLag = Duration.ofMillis(3)
                maxCompactionLag = Duration.ofMillis(35)
                deleteRetention = Duration.ofMillis(75)
                retention = Duration.ofMillis(250)
                segments = 4
            })
        }
        journal(topics)
        val config = MaintenanceConfig { interval = Duration.ofMillis(10) }
        var checks = 0
        var kills = 0
        FaultProxy(db.port).use { proxy ->
            HikariDataSource(HikariConfig().apply {
                dataSource = db.proxied(proxy.port)
                maximumPoolSize = 9
                connectionTimeout = 1500
                validationTimeout = 500
            }).use { pool ->
                Publisher(pool, PublisherConfig { automaticCleanup = false }).use { publisher ->
                    val workers = List(4) { Maintenance(object : javax.sql.DataSource by pool {}, config) }
                    try {
                        val end = System.nanoTime() + SECONDS.toNanos(5)
                        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                            proxy.enabled = true
                            val writers = List(3) { writer ->
                                tasks.submit {
                                    for (turn in 0 until 600) {
                                        if (System.nanoTime() >= end) break
                                        val t = topics[turn%2]
                                        val input = List(6) { i ->
                                            val key = "k${(turn+i*7)%89}".toByteArray()
                                            val value = if ((turn+i)%5==0) null else "$writer-$turn-$i".toByteArray()
                                            PublishRecord(t, value, key)
                                        }
                                        fun remember(i: Int, result: PublishedRecord) {
                                            val id = "${t.id}/${result.partition}/${result.offset}"
                                            val record = input[i]
                                            val data = "${record.key!!.decodeToString()}/${record.value?.decodeToString()}"
                                            check(confirmed.put(id,data)==null)
                                        }
                                        try {
                                            when (writer) {
                                                0 -> publisher.publish(input).forEachIndexed(::remember)
                                                1 -> input.map { publisher.send(it) }.forEachIndexed { i, future ->
                                                    try { remember(i, future.get(3, SECONDS)) }
                                                    catch (e: ExecutionException) { disconnect(e.cause!!) }
                                                }
                                                else -> pool.transaction { publisher.publish(it, input) }.forEachIndexed(::remember)
                                            }
                                        } catch (e: SQLException) { disconnect(e) }
                                    }
                                }
                            }
                            try {
                                while (System.nanoTime() < end) {
                                    checkSnapshot(topics)
                                    if (++checks%4 == 0) kills += db.query("""
                                        SELECT pg_terminate_backend(pid) FROM pg_stat_activity
                                        WHERE datname=current_database() AND application_name='mixed' ORDER BY pid LIMIT 1
                                    """).count { it=="t" }
                                }
                            } finally { proxy.enabled = false }
                            writers.forEach { it.get(5, SECONDS) }
                        }
                    } finally { workers.forEach { it.close() } }
                }
            }
            println("snapshots=$checks kills=$kills lostReplies=${proxy.lostReplies} confirmed=${confirmed.size}")
            assertTrue(checks>=4 && kills>0 && proxy.lostReplies.get()>0 && confirmed.isNotEmpty())
        }
        checkSnapshot(topics)
        val all = db.query("""
            SELECT t||'/'||p||'/'||n||'/'||jpgmq.utf8(k)||'/'||coalesce(jpgmq.utf8(v),'null') FROM history
        """).toSet()
        for ((id,data) in confirmed) check("$id/$data" in all)
        assertEquals("2", scalar("SELECT count(*) FROM jpgmq.topics WHERE first_segment>0 AND last_error IS NULL"))
        println("journal=${all.size} floors=" + db.query("SELECT row_to_json(c)::text FROM jpgmq.compaction c"))
    }

    private fun disconnect(error: Throwable) {
        if (error is SQLTransientConnectionException) return
        if (error is SQLException && (error.sqlState?.startsWith("08")==true || error.sqlState=="57P01")) return
        throw error
    }
}
