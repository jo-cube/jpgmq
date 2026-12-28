package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.postgresql.util.PSQLException

internal class CleanupViewTest : CompactFixture() {
    private fun status() = scalar("SELECT status||'/'||work FROM jpgmq.cleanup WHERE topic='${topic.config.name}' AND overdue_since<=now()")

    @Test fun `a reader without table access can diagnose a missing worker`() {
        publish()
        due()
        db.execute("UPDATE jpgmq.heads SET first_append=now()-interval '30 days' WHERE topic_id=${topic.id} AND first_append IS NOT NULL")
        val role = db.name + "_watch"
        db.executeAsAdmin("CREATE ROLE $role; GRANT $role TO ${db.name}")
        try {
            db.execute("GRANT USAGE ON SCHEMA jpgmq TO $role; GRANT SELECT ON jpgmq.cleanup TO $role")
            source.connection.use { c ->
                c.createStatement().use { s ->
                    s.execute("SET ROLE $role")
                    s.executeQuery("SELECT status,work,overdue_since,pending FROM jpgmq.cleanup").use {
                        assertTrue(it.next())
                        assertEquals("no recent worker", it.getString(1))
                        assertEquals("rotate", it.getString(2))
                        assertNotNull(it.getTimestamp(3))
                        assertEquals(1, it.getLong(4))
                    }
                    assertThrows(java.sql.SQLException::class.java) { s.execute("SELECT * FROM jpgmq.topics") }
                }
            }
        } finally {
            db.execute("DROP OWNED BY $role")
            db.executeAsAdmin("DROP ROLE $role")
        }
    }

    @Test fun `failed writes and cleanup report the constraint without quoting the row`() {
        state()
        put(item("first"))
        rotate()
        db.execute("""
            CREATE TABLE restricted (v text CONSTRAINT no_customer CHECK (v IS NULL));
            CREATE FUNCTION reject_row() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN INSERT INTO public.restricted VALUES ('customer 4711'); RETURN NEW; END $$;
            CREATE TRIGGER reject BEFORE INSERT ON $log FOR EACH ROW EXECUTE FUNCTION reject_row();
            CREATE TRIGGER reject BEFORE INSERT ON $latest FOR EACH ROW EXECUTE FUNCTION reject_row();
            UPDATE jpgmq.cleanup_clock SET looked_at='-infinity', reported_at='-infinity'
        """)
        val failure = assertThrows(PublicationException::class.java) { put(item("second")) }
        val cause = assertInstanceOf(PSQLException::class.java, failure.cause)
        assertTrue("customer 4711" in cause.serverErrorMessage!!.detail!!)
        val warnings = mutableListOf<String>()
        CleanupSchedule(warn = warnings::add, pass = { _, _, _, _, _ -> throw cause }).run(source, null)
        CleanupSchedule(warn = warnings::add).run(source, MaintenanceConfig())
        assertEquals(2, warnings.size)
        assertTrue("state" in warnings.last())
        val stored = scalar("SELECT last_error FROM jpgmq.cleanup WHERE topic='state'")
        for (text in warnings + stored + failure.message!! + CommitException(WriteOutcome.NOT_COMMITTED, cause).message!!) {
            assertTrue("23514" in text && "no_customer" in text, text)
            assertFalse("customer 4711" in text, text)
            assertEquals(1, text.lines().size)
        }
    }

    @Test fun `blocked heads and failed cleanup stay visible until recovery`() {
        publish()
        due()
        maintain(source)
        source.connection.use { c ->
            c.autoCommit = false
            c.createStatement().use { it.execute("SELECT * FROM jpgmq.heads WHERE partition_id=0 FOR UPDATE") }
            repeat(2) { maintain(source) }
            assertEquals("blocked/move heads", status())
            c.rollback()
        }
        wake()
        repeat(2) { maintain(source) }
        expire(0)
        db.execute("ALTER TABLE ${log}_0 RENAME TO unavailable")
        assertTrue(cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 100).failure!!.startsWith("42P01"))
        assertEquals("failing/empty segment", status())
        db.execute("ALTER TABLE jpgmq.unavailable RENAME TO log_${topic.id}_0")
        wake()
        maintain(source)
        assertEquals("idle", scalar("SELECT status FROM jpgmq.cleanup"))
    }

    @Test fun `a pass reports outstanding offsets and a short aim does not cancel it`() {
        state()
        repeat(4) { put(item("k")) }
        rotate()
        db.execute("UPDATE jpgmq.topics SET pass_limit=2 WHERE id=${topic.id}")
        assertEquals("pending/compact", status())
        val pass = cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 1)
        assertNull(pass.failure)
        assertEquals(2.0, pass.waiting)
        assertEquals(2L, scalar("SELECT compacted_to FROM $floors").toLong())
    }

    @Test fun `initial self-healing timeouts stay readable without marking failing until repeated`() {
        state()
        repeat(8) { put(item("$it")) }
        rotate()
        fun reportCount() = cleanupReport(source, DEFAULT_REQUEST_TIMEOUT).size
        source.connection.use { blocker ->
            blocker.autoCommit = false
            blocker.createStatement().use { it.execute("LOCK $latest IN SHARE MODE") }
            for (attempt in 1..2) {
                db.execute("UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE topic_id=${topic.id}")
                db.execute("UPDATE jpgmq.topics SET next_phase=1, next_run='-infinity' WHERE id=${topic.id}")
                assertTrue(cleanupPass(source, 0, java.time.Duration.ofMillis(250), 50).failure!!.startsWith("57014"))
                assertTrue(scalar("SELECT last_error FROM jpgmq.cleanup WHERE topic='state'").startsWith("57014"))
                assertEquals("pending", scalar("SELECT status FROM jpgmq.cleanup WHERE topic='state'"), "attempt $attempt")
                assertEquals(0, reportCount(), "attempt $attempt should not alert")
            }
            db.execute("UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE topic_id=${topic.id}")
            db.execute("UPDATE jpgmq.topics SET next_phase=1, next_run='-infinity' WHERE id=${topic.id}")
            assertTrue(cleanupPass(source, 0, java.time.Duration.ofMillis(250), 50).failure!!.startsWith("57014"))
            assertEquals("failing", scalar("SELECT status FROM jpgmq.cleanup WHERE topic='state'"))
            assertEquals(1, reportCount())
            blocker.rollback()
        }
        db.execute("UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE topic_id=${topic.id}")
        wake()
        repeat(6) { maintain(source) }
        assertEquals("idle", scalar("SELECT status FROM jpgmq.cleanup WHERE topic='state'"))
        assertEquals("", scalar("SELECT coalesce(last_error,'') FROM jpgmq.cleanup WHERE topic='state'"))
    }

    @Test fun `cleanup and warnings show the three highest priority errors and count the rest`() {
        topic = create(TopicConfig("wide", 1000) { cleanupPolicy = CleanupPolicy.COMPACT })
        db.execute("""
            UPDATE jpgmq.floors SET fold_retry_at=now()+interval '1 hour',
                fold_error=CASE WHEN partition_id=0 THEN '57014 cancelled' ELSE 'P0001 part '||partition_id END,
                fold_failures=CASE WHEN partition_id=0 THEN 10 ELSE greatest(1,9-partition_id) END
            WHERE topic_id=${topic.id};
            UPDATE jpgmq.topics SET last_error='previous', next_run='-infinity' WHERE id=${topic.id}
        """)
        assertEquals(topic.id, maintain(source))
        val summary = "P0001 part 1 | P0001 part 2 | P0001 part 3 | 997 more"
        assertEquals(summary, scalar("SELECT last_error FROM $catalog"))
        assertEquals("10", scalar("SELECT failures FROM $catalog"))
        assertTrue(cleanupReport(source, DEFAULT_REQUEST_TIMEOUT).single().startsWith("SQLSTATE $summary - "))
    }

    @Test fun `a real fold error marks failing immediately even if another partition timed out`() {
        topic = create(TopicConfig("two", 2) { cleanupPolicy = CleanupPolicy.COMPACT })
        put(*Array(16) { item("k$it") })
        rotate()
        // Force a real error on partition 0 (key collision via altered latest row) after folding once.
        repeat(4) { maintain(source) }
        db.execute("UPDATE $latest SET key='wrong' WHERE partition_id=0")
        put(*Array(16) { item("k$it") })
        rotate()
        db.execute("UPDATE jpgmq.topics SET fold_partition=0, next_phase=1 WHERE id=${topic.id}")
        assertTrue(cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 100).failure!!.startsWith("P0001"))
        assertEquals("failing", scalar("SELECT status FROM jpgmq.cleanup WHERE topic='two'"))
        // Now partition 1 hits a single 57014; the real error on partition 0 must stay visible and failing.
        source.connection.use { blocker ->
            blocker.autoCommit = false
            blocker.createStatement().use { it.execute("LOCK $latest IN SHARE MODE") }
            db.execute("UPDATE jpgmq.topics SET fold_partition=1, next_phase=1, next_run='-infinity' WHERE id=${topic.id}")
            assertTrue(cleanupPass(source, 0, java.time.Duration.ofMillis(250), 50).failure!!.startsWith("57014"))
            blocker.rollback()
        }
        assertEquals("failing", scalar("SELECT status FROM jpgmq.cleanup WHERE topic='two'"))
        assertTrue(scalar("SELECT last_error FROM jpgmq.cleanup WHERE topic='two'").startsWith("P0001"))
    }
}
