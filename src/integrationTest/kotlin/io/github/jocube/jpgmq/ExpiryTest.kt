package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class ExpiryTest : CompactFixture() {
    @Test fun `marker retention starts after commit and ignores intervening live keys`() {
        state()
        put(item("x", null), item("live"), item("y", null), item("z", null))
        rotate()
        steps()
        db.execute("UPDATE $latest SET compacted_at=now()-interval '2 days' WHERE key<>'y'")
        steps(3)
        assertEquals("4/0/0/4", floor())
        assertNull(maintain(source))
        db.execute("UPDATE jpgmq.floors SET marker_seen_at=now()-interval '2 days'")
        wake()
        steps()
        assertEquals("4/1/0/3", floor())
        assertEquals(listOf("1", "2", "3"), db.query("SELECT record_offset FROM $latest ORDER BY record_offset"))
        put(item("y", "again"))
        rotate()
        steps(3)
        assertEquals("5/4/0/2", floor())
        assertEquals("again", scalar("SELECT jpgmq.utf8(value) FROM $latest WHERE key='y'"))
    }

    @Test fun `age expires only the first unbroken prefix including markers`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        repeat(3) { put(item("$it", if (it == 2) null else "v")) }
        db.execute("UPDATE $log SET appended_at=now()-interval '10 days' WHERE base_offset<>1")
        rotate()
        steps(4)
        assertEquals("3/0/1/2", floor())
        db.execute("UPDATE $latest SET appended_at=now()+interval '10 days' WHERE record_offset=1")
        wake()
        steps()
        assertEquals("3/0/1/2", floor())
        db.execute("UPDATE $latest SET appended_at=now()-interval '8 days' WHERE record_offset=1")
        wake()
        steps()
        assertEquals("3/0/3/0", floor())
    }

    @Test fun `a delayed age delete must match the judged version`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        put(item("x"), item("y"))
        rotate()
        steps(2)
        db.execute("UPDATE $latest SET appended_at=now()-interval '9 days' WHERE record_offset=0")
        source.connection.use { writer ->
            writer.autoCommit = false
            // Fault outside the library: defeat the topic gate and replace the
            // tuple between selection and PostgreSQL's post-wait recheck.
            writer.createStatement().use { it.execute("UPDATE $latest SET record_offset=2 WHERE key='x'") }
            Executors.newVirtualThreadPerTaskExecutor().use { pool ->
                val expiry = pool.submit<Long?> { maintain(source) }
                try { waitForBlocker(writer) } finally { writer.commit() }
                assertEquals(topic.id, expiry.get(5, SECONDS))
            }
        }
        assertTrue(scalar("SELECT coalesce(last_error,'') FROM $catalog").contains("version"))
        assertEquals("2", scalar("SELECT record_offset FROM $latest WHERE key='x'"))
        assertEquals("2/0/0/2", floor())
    }

    @Test fun `the topic lock orders both expiry and replacement first`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        for (expiryFirst in listOf(false, true)) {
            put(item("key", "old"))
            rotate()
            steps(2)
            put(item("key", "new"))
            rotate()
            db.execute("UPDATE $latest SET appended_at=now()-interval '9 days'")
            db.execute("UPDATE jpgmq.topics SET next_phase=${if (expiryFirst) 3 else 1} WHERE id=${topic.id}")
            source.connection.use { first ->
                first.autoCommit = false
                first.createStatement().use { it.execute("SELECT jpgmq.maintain(0)") }
                assertNull(maintain(source))
                first.commit()
            }
            if (expiryFirst) {
                assertEquals("3/0/3/0", floor())
                steps()
            }
            steps()
            assertEquals("new", scalar("SELECT jpgmq.utf8(value) FROM $latest WHERE key='key'"))
            assertEquals(if (expiryFirst) "4/0/3/1" else "2/0/0/1", floor())
        }
    }

    @Test fun `a marker born and forgotten without a previous value advances H only`() {
        state { deleteRetention = Duration.ZERO }
        put(item("new", null))
        rotate()
        steps(3)
        assertEquals("1/1/0/0", floor())
        put(item("new", "live"))
        rotate()
        steps(2)
        assertEquals("2/1/0/1", floor())
    }
}
