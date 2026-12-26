package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration

internal open class CompactFixture : StorageFixture() {
    val log get() = "jpgmq.log_${topic.id}"
    val latest get() = "jpgmq.latest_${topic.id}"
    val catalog get() = "jpgmq.topics WHERE id=${topic.id}"
    val floors get() = "jpgmq.floors WHERE topic_id=${topic.id}"

    fun state(configure: TopicConfig.Options.() -> Unit = {}) {
        topic = create(TopicConfig("state", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            segments = 3
            configure()
        })
    }

    fun item(key: String, value: String? = key) = PublishRecord(topic, key.toByteArray(), value?.toByteArray())
    fun put(vararg items: PublishRecord) = Publisher(source, PublisherConfig { automaticCleanup = false }).use { it.publish(items.toList()) }
    fun floor() = scalar("SELECT compacted_to||'/'||forgotten_to||'/'||expired_to||'/'||live_keys FROM $floors")
    fun steps(n: Int = 1) = repeat(n) {
        assertEquals(topic.id, maintain(source))
        assertEquals("", scalar("SELECT coalesce(last_error,'') FROM $catalog"))
    }
    fun retryNow() = db.execute("""
        UPDATE jpgmq.topics SET next_run='-infinity', retries=(
            SELECT array_agg((e.stage,e.part,'-infinity',e.attempts,e.message)::jpgmq.cleanup_retry)
            FROM unnest(retries) e
        ) WHERE id=${topic.id}
    """)
    fun wake() = db.execute("UPDATE jpgmq.topics SET next_run='-infinity' WHERE id=${topic.id}")
}

internal class CompactionTest : CompactFixture() {
    @Test fun `closed prefix only and exact winners across rows and turns`() {
        state()
        put(item("a"), item("a", null), item("a", ""), item("b", null))
        put(item("b", "live"), item("missing", null))
        rotate()
        put(item("a", "open"))
        steps()
        assertEquals("6/0/0/3", floor())
        assertEquals(listOf("2:", "4:live", "5:null"), db.query(
            "SELECT record_offset||':'||coalesce(jpgmq.utf8(value),'null') FROM $latest ORDER BY record_offset",
        ))
        steps(2)
        assertEquals("6", scalar("SELECT base_offset FROM $log"))
        rotate()
        steps(2)
        assertEquals("7/0/0/3", floor())
        assertEquals("open", scalar("SELECT jpgmq.utf8(value) FROM $latest WHERE key='a'"))
    }

    @Test fun `a young row stops a pass and prevents emptying even if the clock reverses`() {
        state { minCompactionLag = Duration.ofDays(1) }
        repeat(3) { put(item("$it")) }
        db.execute("UPDATE $log SET appended_at=clock_timestamp()-interval '2 days' WHERE base_offset<>1")
        rotate()
        steps()
        assertEquals("1/0/0/1", floor())
        steps(2)
        assertEquals("1/0/0/1", floor())
        assertEquals("3", scalar("SELECT count(*) FROM $log"))
        assertNull(maintain(source))
        db.execute("UPDATE $log SET appended_at=clock_timestamp()-interval '3 days' WHERE base_offset=1")
        db.execute("UPDATE jpgmq.floors SET waiting_since=NULL")
        wake()
        steps(2)
        assertEquals("3/0/0/3", floor())
        assertEquals("0", scalar("SELECT count(*) FROM $log"))
    }

    @Test fun `a row can fold from the moment it reaches the minimum lag and not before`() {
        state()
        put(item("key"))
        // One statement sees one time, so no clock change can come between.
        db.execute("""
            DO $$ DECLARE t jpgmq.topics; BEGIN
                SELECT * INTO t FROM $catalog;
                UPDATE $log SET appended_at=statement_timestamp()+interval '1 microsecond';
                ASSERT jpgmq.fold_end(t,0,0,1)=0, 'A message from the future must wait';
                UPDATE $log SET appended_at=statement_timestamp();
                ASSERT jpgmq.fold_end(t,0,0,1)=1, 'A message must not wait any longer';
            END $$
        """)
    }

    @Test fun `a forced identity conflict leaves the original key value and floor intact`() {
        state()
        put(item("original"))
        rotate()
        steps(2)
        db.execute("UPDATE $latest SET key_hash=substr(sha256('different'::bytea),1,16)")
        put(item("different"), item("other"))
        rotate()
        assertEquals(topic.id, maintain(source))
        assertEquals("1/0/0/1", floor())
        assertTrue(scalar("SELECT coalesce(last_error,'') FROM $catalog").contains("collision"))
        assertEquals("original", scalar("SELECT jpgmq.utf8(value) FROM $latest"))
        maintain(source) // discover any remaining work before going idle
        assertNull(maintain(source))
    }

    @Test fun `one full row can exceed work_mem when expanded but values still stream`() {
        state { maxMessageBytes = 4 * MIB; compression = Compression.OFF }
        val bytes = ByteArray(10000) { it.toByte() }
        Publisher(source).use { p -> p.publish(List(419) { PublishRecord(topic, "$it".toByteArray(), bytes) }) }
        assertEquals("1", scalar("SELECT count(*) FROM $log"))
        rotate()
        steps()
        assertEquals("419/0/0/419", floor())
        assertEquals("419", scalar("SELECT count(*) FROM $latest WHERE octet_length(value)=10000"))
        assertEquals("0", scalar("SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()"))
    }

    @Test fun `never cross a missing log row`() {
        state()
        repeat(3) { put(item("$it")) }
        rotate()
        db.execute("DELETE FROM $log WHERE base_offset=1")
        maintain(source)
        assertTrue(scalar("SELECT last_error FROM $catalog").contains("offset 1"))
        assertEquals("0/0/0/0", floor())
    }

    @Test fun `size trigger uses both the minimum and the dirty ratio`() {
        state { minCleanableDirtyRatio = 0.8 }
        fun batch(n: Int) = Publisher(source, PublisherConfig { automaticCleanup = false }).use { p -> p.publish(List(n) { item("$it") }) }
        batch(5000)
        steps()
        assertEquals("0", scalar("SELECT write_segment FROM $catalog"))
        batch(5000)
        wake()
        steps(3) // open, move and close
        while (scalar("SELECT compacted_to FROM $floors") != "10000") steps()
        steps() // empty
        assertEquals("10000/0/0/5000", floor())
        repeat(2) { batch(5000) }
        steps()
        assertEquals("1", scalar("SELECT write_segment FROM $catalog"))
        repeat(2) { batch(5000) }
        wake()
        steps()
        assertEquals("2", scalar("SELECT write_segment FROM $catalog"))
    }

    @Test fun `bytes can trigger an early turn and stop a pass before the next whole row`() {
        state()
        db.execute("UPDATE jpgmq.topics SET pass_limit=100000 WHERE id=${topic.id}")
        // Construct full rows on the server to avoid copying 65 MiB across the wire.
        db.execute("""
            INSERT INTO $log (base_offset,last_offset,partition_id,slot,bytes,keys,vals,key_prints)
            SELECT i,i,0,0,$MIB,ARRAY['k'::bytea],ARRAY[repeat('v',${MIB-1})::bytea],
                ARRAY[((crc32c('k'::bytea)+2147483648)%4294967296-2147483648)::int] FROM generate_series(0,64) i;
            UPDATE jpgmq.heads SET next_offset=65 WHERE topic_id=${topic.id}
        """)
        wake()
        steps(4)
        assertEquals("64/0/0/1", floor())
        assertEquals("63", scalar("SELECT record_offset FROM $latest"))
        steps(2)
        assertEquals("65/0/0/1", floor())
        assertEquals("0", scalar("SELECT count(*) FROM $log"))
    }

    @Test fun `combined retention can trigger an earlier turn than max lag`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE; segments = 5; retention = Duration.ofDays(3) }
        put(item("quiet"))
        db.execute("UPDATE jpgmq.topics SET opened_at=now()-interval '25 hours' WHERE id=${topic.id}")
        wake()
        steps()
        assertEquals("1", scalar("SELECT write_segment FROM $catalog"))
    }

    @Test fun `a timed out pass rolls back halves its budget and grows after progress`() {
        state()
        repeat(8) { put(item("$it")) }
        rotate()
        source.connection.use { blocker ->
            blocker.autoCommit = false
            blocker.createStatement().use { it.execute("LOCK $latest IN SHARE MODE") }
            assertEquals(topic.id, maintain(source, requestTimeout = Duration.ofMillis(300)))
            blocker.rollback()
        }
        assertEquals("0/0/0/0", floor())
        assertEquals("4", scalar("SELECT pass_limit FROM $catalog"))
        assertTrue(scalar("SELECT last_error FROM $catalog").startsWith("57014"))
        db.execute("UPDATE jpgmq.floors SET fold_retry_at='-infinity'")
        wake()
        steps()
        assertEquals("4/0/0/4", floor())
        assertEquals("8", scalar("SELECT pass_limit FROM $catalog"))
        steps(2)
        assertEquals("8/0/0/8", floor())
    }
}
