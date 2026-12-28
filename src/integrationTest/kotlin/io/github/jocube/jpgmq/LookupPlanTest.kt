package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection

internal class LookupPlanTest : StorageFixture() {
    /** One message per row over four tables. Half of a compacted topic is folded. */
    private fun fill(topic: Topic, rows: Int) {
        val folded = if (topic.compacted) rows / 2 else 0
        db.execute("""
            INSERT INTO jpgmq.log_${topic.id}(partition_id,slot,base_offset,last_offset,bytes,keys,vals,key_prints,appended_at)
            SELECT p,n*4/$rows,n,n,9,ARRAY['k'::bytea],ARRAY['v'::bytea],ARRAY[0],timestamptz '2026-01-01'+n*interval '1 second'
            FROM generate_series(0,1) p, generate_series($folded,$rows-1) n;
            UPDATE jpgmq.heads SET next_offset=$rows WHERE topic_id=${topic.id}
        """)
        if (topic.compacted) db.execute("""
            INSERT INTO jpgmq.latest_${topic.id}(record_offset,appended_at,compacted_at,partition_id,key_hash,key,value)
            SELECT n,timestamptz '2026-01-01'+n*interval '1 second',now(),p,int8send(n),int8send(n),'v'
            FROM generate_series(0,1) p, generate_series(0,$folded-1) n;
            UPDATE jpgmq.floors SET compacted_to=$folded,live_keys=$folded WHERE topic_id=${topic.id}
        """)
    }

    private fun Connection.pages(call: String): Int {
        val plan = strings("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) SELECT * FROM jpgmq.$call").single()!!
        fun count(name: String) = plan.substringAfter("\"$name\": ").takeWhile { it.isDigit() }.toInt()
        return count("Shared Hit Blocks") + count("Shared Read Blocks")
    }

    @Test fun `the pages read for an offset an age or a time hardly grow with the topic`() {
        for (policy in listOf(CleanupPolicy.DELETE, CleanupPolicy.COMPACT)) {
            val sizes = listOf(1000, 60_000)
            for (rows in sizes) fill(create(TopicConfig("${policy}_$rows", 2) { cleanupPolicy = policy }), rows)
            // First without statistics, as in a new database.
            for (analyzed in listOf(false, true)) {
                if (analyzed) db.execute("ANALYZE")
                source.connection.use { c ->
                    fun compare(limit: Int, call: (String, Int) -> String) {
                        val (small, large) = sizes.map { rows ->
                            val sql = call("'${policy}_$rows'", rows)
                            c.pages(sql) // Loads the catalog.
                            c.pages(sql)
                        }
                        println("$policy analyzed=$analyzed ${call("t", 60_000)}: $small, $large pages")
                        assertTrue(large <= limit && large <= 2 * small + 20, "${call("t", 0)}: $small, $large pages")
                    }
                    for (part in listOf(1, 4)) {
                        compare(80) { t, rows -> "message_at($t,1,${rows / 5 * part})" }
                        compare(1000) { t, rows -> "offsets_for_times($t,timestamptz '2026-01-01'+${rows / 5 * part}*interval '1 second')" }
                        compare(1500) { t, rows -> "messages_since($t,timestamptz '2026-01-01'+${rows / 5 * part}*interval '1 second',20)" }
                    }
                    compare(300) { t, _ -> "latest_messages($t,20)" }
                    compare(200) { t, _ -> "latest_messages($t,20,1)" }
                }
            }
        }
    }
}
