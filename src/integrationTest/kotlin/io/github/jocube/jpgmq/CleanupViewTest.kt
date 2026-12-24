package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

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

    @Test fun `worker reports identify the failed topic and state without forwarding error text`() {
        db.execute("UPDATE jpgmq.topics SET last_error='XX000 sensitive detail' WHERE id=${topic.id}")
        val line = cleanupReport(source, DEFAULT_REQUEST_TIMEOUT).single()
        assertTrue(topic.config.name in line && "XX000" in line)
        assertFalse("sensitive" in line)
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
}
