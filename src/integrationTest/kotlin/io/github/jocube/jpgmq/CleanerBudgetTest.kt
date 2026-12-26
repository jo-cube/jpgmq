package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration

internal class CleanerBudgetTest : CompactFixture() {
    @Test fun `failed expiry lets pending folds finish and stays visible until retry`() {
        topic = create(TopicConfig("state", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = Duration.ZERO
        })
        put(*Array(64) { item("k$it", null) })
        rotate()
        steps()
        assertEquals("1", scalar("SELECT count(*) FROM $floors AND compacted_to=0"))
        db.execute("""
            CREATE FUNCTION stop_expiry() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'expiry failed'; END $$;
            CREATE TRIGGER stop_expiry BEFORE DELETE ON $latest FOR EACH STATEMENT EXECUTE FUNCTION stop_expiry();
            UPDATE jpgmq.topics SET next_phase=2 WHERE id=${topic.id}
        """)
        assertTrue(cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 250).failure!!.contains("expiry failed"))
        repeat(10) {
            wake()
            maintain(source)
        }
        assertEquals("0", scalar("SELECT sum(pending) FROM jpgmq.compaction"))
        assertEquals("failing", scalar("SELECT status FROM jpgmq.cleanup WHERE topic='state'"))
        assertEquals("64", scalar("SELECT count(*) FROM $latest"))
        db.execute("DROP TRIGGER stop_expiry ON $latest; UPDATE jpgmq.topics SET expiry_due='-infinity' WHERE id=${topic.id}")
        wake()
        repeat(4) { maintain(source) }
        assertEquals("0", scalar("SELECT count(*) FROM $latest"))
        assertEquals("t", scalar("SELECT last_error IS NULL FROM $catalog"))
    }

    @Test fun `cancelled DELETE work gives the next topic a turn`() {
        val first = topic.id
        publish()
        due()
        topic = create(TopicConfig("next", 1))
        publish()
        due()
        db.execute("""
            CREATE FUNCTION cancel_turn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE query_canceled; END $$;
            CREATE TRIGGER cancel_turn BEFORE INSERT ON jpgmq.segments FOR EACH ROW
                WHEN (NEW.topic_id=$first) EXECUTE FUNCTION cancel_turn()
        """)
        val worker = CleanupSchedule(warn = {})
        repeat(2) { worker.run(source, MaintenanceConfig()) }
        assertEquals("1", scalar("SELECT write_segment FROM $catalog"))
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.topics WHERE id=$first AND last_error LIKE '57014 %' AND isfinite(next_run)"))
    }

    @Test fun `a cancelled fold never waits again on a locked floor`() {
        state()
        put(item("k"))
        rotate()
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT FROM $floors FOR UPDATE") }
            java.util.concurrent.Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                val pass = tasks.submit<CleanupPass> { cleanupPass(source, 0, Duration.ofMillis(500), 100) }
                try {
                    waitForBlocker(gate)
                    assertTrue(pass.get(2, java.util.concurrent.TimeUnit.SECONDS).failure!!.startsWith("57014"))
                    assertEquals("0/0/0/0", floor())
                } finally { gate.rollback() }
            }
        }
        wake()
        steps()
        assertEquals("1/0/0/1", floor())
    }

    @Test fun `a stuck partition cannot block its neighbours or expiry`() {
        topic = create(TopicConfig("state", 4) {
            cleanupPolicy = CleanupPolicy.COMPACT_DELETE
            deleteRetention = Duration.ZERO
        })
        fun write() = put(*Array(128) { item("$it", if (it % 2 == 0) null else "v") })
        write()
        rotate()
        repeat(12) { maintain(source) }
        db.execute("UPDATE $latest SET key='wrong' WHERE partition_id=1")
        write()
        rotate()
        db.execute("UPDATE jpgmq.topics SET fold_partition=1,next_phase=1 WHERE id=${topic.id}")
        // The failed fold previously waited for its minimum lag. Its old
        // deadline must not defeat the new retry time.
        db.execute("UPDATE jpgmq.floors SET waiting_since=now()-interval '1 day' WHERE partition_id=1")
        maintain(source)
        fun collision() = assertTrue(scalar("SELECT coalesce(last_error,'') FROM $catalog").contains("collision"))
        collision()
        db.execute("UPDATE jpgmq.floors SET fold_retry_at=now()+interval '30 seconds' WHERE partition_id=1")
        repeat(10) { maintain(source) }
        assertEquals("3", scalar("SELECT count(*) FROM jpgmq.compaction WHERE partition<>1 AND pending=0 AND forgotten_to>0"))
        db.execute("UPDATE $latest SET appended_at=now()-interval '9 days' WHERE partition_id<>1")
        wake()
        repeat(5) { maintain(source) }
        assertEquals("3", scalar("SELECT count(*) FROM $floors AND expired_to>0"))
        collision()
        assertEquals("t", scalar("SELECT next_run>=fold_retry_at FROM jpgmq.topics t " +
            "JOIN jpgmq.floors f ON t.id=f.topic_id WHERE t.id=${topic.id} AND f.partition_id=1"))
        db.execute("UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE partition_id=1")
        wake()
        maintain(source)
        assertEquals("2", scalar("SELECT fold_failures FROM $floors AND partition_id=1"))
        db.execute("""
            UPDATE $latest SET key=convert_to(i::text,'UTF8') FROM generate_series(0,127) i
            WHERE partition_id=1 AND key_hash=substr(sha256(convert_to(i::text,'UTF8')),1,16);
            UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE partition_id=1
        """)
        wake()
        steps()
    }

    @Test fun `folds start small and at most double on a fast pass`() {
        state()
        assertEquals("1000", scalar("SELECT pass_limit FROM $catalog"))
        put(*Array(500) { item("$it") })
        rotate()
        steps()
        assertEquals("2000", scalar("SELECT pass_limit FROM $catalog"))
    }

    @Test fun `cancelling expiry leaves the fold budget intact`() {
        state { deleteRetention = Duration.ZERO }
        put(item("k", null))
        rotate()
        steps()
        val before = scalar("SELECT pass_limit FROM $catalog")
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK $latest IN SHARE MODE") }
            maintain(source, requestTimeout = Duration.ofMillis(300))
            gate.rollback()
        }
        assertTrue(scalar("SELECT last_error FROM $catalog").startsWith("57014"))
        assertEquals(before, scalar("SELECT pass_limit FROM $catalog"))
    }

    @Test fun `quiet checks back off but never beyond a known turn`() {
        state { maxCompactionLag = Duration.ofMinutes(5) }
        val history = List(8) {
            wake()
            steps()
            scalar("SELECT concat_ws(',',idle_leaf,idle_inserts,idle_minutes,next_run-now()) FROM $catalog")
        }
        fun delay() = scalar("SELECT extract(epoch FROM next_run-now())::int FROM $catalog").toInt()
        assertTrue(delay() in 3500..3600, history.toString())
        put(item("k"))
        wake()
        steps()
        assertTrue(delay() in 1..300)
    }
}
