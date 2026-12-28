package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration

internal class OverviewTest : StorageFixture() {
    @Test fun `lag names the group and starting floor and cleanup exposes stable diagnostics`() {
        fun columns(name: String) = db.query(
            "SELECT attname FROM pg_attribute WHERE attrelid='jpgmq.$name'::regclass AND attnum>0 AND NOT attisdropped",
        ).toSet()
        val lag = columns("consumer_lag")
        assertTrue("start_floor" in columns("assignments"))
        assertTrue("group_name" in lag && "start_floor" in lag)
        assertFalse("started_at" in lag || "group_id" in lag)
        val cleanup = columns("cleanup")
        assertTrue("blocked_on" in cleanup && "overdue_since" in cleanup)
        assertEquals(emptySet<String>(), cleanup.intersect(setOf("blocked_since", "attempts", "next_run")))
    }

    @Test fun `every view stays cheap with a thousand topics and no statistics`() {
        db.execute("""
            INSERT INTO jpgmq.topics(name,partitions,retention_millis,cleanup_policy,min_compaction_lag_millis,
                max_compaction_lag_millis,min_cleanable_dirty_ratio,delete_retention_millis,partitioner,compression,
                key_lookup,slots,max_message_bytes,first_segment,write_segment)
            SELECT 'many'||i,4,604800000,(ARRAY['DELETE','COMPACT','COMPACT_DELETE'])[i%3+1],0,604800000,0.5,86400000,
                'MURMUR2','LZ4',true,8,1048576,1,2 FROM generate_series(1,1000) i;
            INSERT INTO jpgmq.heads(topic_id,partition_id,next_offset) SELECT id,p,10 FROM jpgmq.topics,generate_series(0,3) p
                WHERE name LIKE 'many%';
            INSERT INTO jpgmq.floors(topic_id,partition_id) SELECT id,p FROM jpgmq.topics,generate_series(0,3) p
                WHERE cleanup_policy<>'DELETE';
            INSERT INTO jpgmq.segments(topic_id,number,closed_at,ends) SELECT id,n,now(),'{4,3,2,1}'
                FROM jpgmq.topics,generate_series(0,1) n WHERE name LIKE 'many%';
            INSERT INTO jpgmq.groups(name) SELECT 'g'||i FROM generate_series(1,5) i;
            INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position)
                SELECT g.id,topic_id,partition_id,5 FROM jpgmq.groups g,jpgmq.heads
        """)
        assertEquals("0", scalar("SELECT count(*) FROM pg_stats WHERE schemaname='jpgmq'"))
        source.connection.use { c ->
            for (view in listOf("cleanup", "compaction", "consumer_lag", "partitions", "topic_overview")) {
                val plan = c.strings("EXPLAIN SELECT * FROM jpgmq.$view").first()!!
                println("$view $plan")
                assertTrue(plan.substringAfter("..").substringBefore(' ').toDouble() < 100_000, "$view $plan")
            }
            assertEquals(listOf("4:6", "3:7", "2:8", "1:9"), c.strings("""
                SELECT first_offset||':'||messages FROM jpgmq.partitions WHERE topic='many3' ORDER BY partition
            """))
            assertEquals("30", c.strings("SELECT messages FROM jpgmq.topic_overview WHERE topic='many3'").single())
            assertEquals("20020", c.strings("SELECT count(*) FROM jpgmq.consumer_lag").single())
        }
    }

    @Test fun `the overview shows only settings that apply and survives the longest`() {
        create(TopicConfig("state", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            minCompactionLag = Duration.ofMinutes(90)
            deleteRetention = Duration.ofMillis(Long.MAX_VALUE)
        })
        create(TopicConfig("forever", 1) { retention = Duration.ofMillis(Long.MAX_VALUE) })
        assertEquals(listOf(
            "events|4|DELETE|7 days|||||8", "forever|1|DELETE|104166666 days 16:00:00|||||8",
            "state|1|COMPACT||01:30:00|7 days|0.5|104166666 days 16:00:00|8",
        ), db.query("""
            SELECT concat_ws('|',topic,partitions,cleanup_policy,coalesce(retention::text,''),coalesce(min_compaction_lag::text,''),
                coalesce(max_compaction_lag::text,''),coalesce(min_cleanable_dirty_ratio::text,''),
                coalesce(delete_retention::text,''),segments) FROM jpgmq.topic_overview ORDER BY topic
        """))
    }

    @Test fun `every statement of the guide runs`() {
        val prices = create(TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        val blocks = java.nio.file.Files.readString(java.nio.file.Path.of("docs/looking-inside.md"))
            .split("```sql").drop(1).map { it.substringBefore("```").replace("log_3 ", "log_${prices.id} ") }
        assertEquals(10, blocks.size)
        source.connection.use { c -> for (block in blocks) c.createStatement().use { it.execute(block) } }
    }

    @Test fun `lag shows a group that stands before messages which no longer exist`() {
        publish(3)
        consumer(limit = 1).use { it.commit(it.poll(Duration.ZERO)) }
        rotate()
        expire(0)
        assertEquals(topic.id, maintain(source))
        publish(1)
        assertEquals("1/3/4/3", scalar("""
            SELECT position||'/'||first_offset||'/'||head||'/'||distance FROM jpgmq.consumer_lag WHERE partition=0
        """))
    }
}
