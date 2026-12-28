package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.postgresql.PGConnection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class CleanupOverlapTest : CompactFixture() {
    private fun pass() = cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 250)

    private fun errors(vararg expected: String) {
        val error = scalar("SELECT coalesce(last_error,'') FROM jpgmq.cleanup WHERE topic='state'")
        for (fault in listOf("marker fault", "age fault", "fold fault")) {
            assertEquals(fault in expected, fault in error, "$fault in [$error]")
        }
        if (expected.isEmpty()) assertEquals("", error)
    }

    @ParameterizedTest
    @EnumSource(value = CleanupPolicy::class, names = ["COMPACT", "COMPACT_DELETE"])
    fun `each failed step keeps its diagnostic until its own retry`(policy: CleanupPolicy) {
        topic = create(TopicConfig("state", 3) {
            cleanupPolicy = policy
            deleteRetention = Duration.ZERO
        })
        // One old value followed by a recent marker. The two expiry scans
        // have disjoint work, even if the age scan runs first.
        put(PublishRecord(topic, keyFor(0), byteArrayOf(1)), PublishRecord(topic, keyFor(1), null))
        rotate()
        steps(2)
        db.execute("UPDATE jpgmq.topics SET next_phase=4 WHERE id=${topic.id}")
        steps()
        db.execute("""
            UPDATE $latest SET appended_at=now()-interval '10 days' WHERE partition_id=0;
            CREATE FUNCTION fail_work() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN
                IF TG_OP='INSERT' THEN RAISE EXCEPTION 'fold fault'; END IF;
                IF OLD.value IS NULL THEN RAISE EXCEPTION 'marker fault'; END IF;
                RAISE EXCEPTION 'age fault';
            END $$;
            CREATE TRIGGER refuse_delete BEFORE DELETE ON $latest FOR EACH ROW EXECUTE FUNCTION fail_work();
            UPDATE jpgmq.topics SET next_phase=2 WHERE id=${topic.id}
        """)
        assertTrue(pass().failure!!.contains("marker fault"))
        val expired = mutableListOf("marker fault")
        errors(*expired.toTypedArray())
        if (policy == CleanupPolicy.COMPACT_DELETE) {
            assertTrue(pass().failure.orEmpty().contains("age fault"), "age scan deferred by marker failure")
            expired.add("age fault")
            errors(*expired.toTypedArray())
        }
        // Close a second segment and fail just its first partition.
        val keys = generateSequence(0) { it + 1 }.map { "new$it".toByteArray() }
        put(*Array(3) { p ->
            PublishRecord(topic, keys.first { (murmur2(it) and Int.MAX_VALUE) % 3 == p }, byteArrayOf(2))
        })
        db.execute("""
            CREATE TRIGGER refuse_fold BEFORE INSERT ON $latest FOR EACH ROW
                WHEN (NEW.partition_id=0) EXECUTE FUNCTION fail_work();
            UPDATE jpgmq.topics SET next_phase=0,fold_partition=0 WHERE id=${topic.id}
        """)
        rotate()
        assertTrue(pass().failure.orEmpty().contains("fold fault"))
        errors("fold fault", *expired.toTypedArray())
        repeat(8) { pass() }
        assertEquals(listOf("1", "2", "1"), db.query("SELECT compacted_to FROM $floors ORDER BY partition_id"))
        errors("fold fault", *expired.toTypedArray())
        assertNull(pass().id, "no immediate retry while all remaining work is backed off")
        db.execute("""
            DROP TRIGGER refuse_fold ON $latest;
            DROP TRIGGER refuse_delete ON $latest;
            UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE fold_error IS NOT NULL;
            UPDATE jpgmq.topics SET next_phase=1 WHERE id=${topic.id}
        """)
        wake()
        assertTrue(pass().done!!.startsWith("fold "))
        errors(*expired.toTypedArray())
        retryNow()
        repeat(5) { pass() }
        assertEquals("t", scalar("SELECT last_error IS NULL AND first_segment=write_segment FROM $catalog"))
        errors()
        assertEquals("0", scalar("SELECT sum(pending) FROM jpgmq.compaction"))
        assertEquals(if (policy == CleanupPolicy.COMPACT) "4" else "3", scalar("SELECT count(*) FROM $latest"))
    }

    @Test fun `a cancelled retry preserves the underlying fold and expiry errors`() {
        state { deleteRetention = Duration.ZERO }
        put(item("marker", null))
        rotate()
        for ((operation, fault) in listOf("INSERT" to "fold fault", "DELETE" to "marker fault")) {
            fun reject(body: String) = db.execute("""
                CREATE OR REPLACE FUNCTION reject() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN RAISE $body; END $$;
                CREATE OR REPLACE TRIGGER reject BEFORE $operation ON $latest FOR EACH ROW EXECUTE FUNCTION reject()
            """)
            reject("EXCEPTION '$fault'")
            assertTrue(pass().failure.orEmpty().contains(fault))
            fun retry() {
                db.execute("UPDATE jpgmq.floors SET fold_retry_at='-infinity' WHERE fold_error IS NOT NULL")
                db.execute("UPDATE jpgmq.topics SET next_phase=1 WHERE id=${topic.id}")
                retryNow()
            }
            reject("query_canceled")
            retry()
            assertTrue(pass().failure.orEmpty().startsWith("57014"))
            errors(fault)
            db.execute("DROP TRIGGER reject ON $latest")
            retry()
            steps()
            errors()
        }
    }

    @Test fun `a cancelled expiry scan without a partition leaves folds runnable`() {
        state { deleteRetention = Duration.ZERO }
        put(item("row", null))
        rotate()
        db.execute("UPDATE jpgmq.topics SET next_phase=2 WHERE id=${topic.id}")
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK $latest IN ACCESS EXCLUSIVE MODE") }
            try {
                val cancelled = cleanupPass(source, 0, Duration.ofMillis(300), 100)
                assertTrue(cancelled.failure.orEmpty().startsWith("57014"))
                assertTrue(cancelled.done.orEmpty().startsWith("expire_markers"))
            } finally {
                gate.rollback()
            }
        }
        assertEquals("fold 1 state", pass().done)
        assertTrue(scalar("SELECT last_error FROM $catalog").startsWith("57014"))
        retryNow()
        steps()
        assertEquals("1/1/0/0", floor())
    }

    @Test fun `an elapsed floor deadline cannot spin a paused fold scan`() {
        state()
        put(item("row"))
        rotate()
        db.execute("""
            UPDATE jpgmq.floors SET fold_retry_at='-infinity',fold_error='57014 previous',fold_failures=1;
            UPDATE jpgmq.topics SET next_phase=1,last_error='57014 previous',failures=1 WHERE id=${topic.id}
        """)
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("LOCK $log IN ACCESS EXCLUSIVE MODE") }
            try {
                val cancelled = cleanupPass(source, 0, Duration.ofMillis(300), 100)
                assertTrue(cancelled.failure.orEmpty().startsWith("57014"))
                assertTrue(cancelled.done.orEmpty().startsWith("fold"))
            } finally {
                gate.rollback()
            }
        }
        assertEquals("check 0 state", pass().done)
        assertNull(pass().id)
        retryNow()
        steps()
        assertEquals("1/0/0/1", floor())
    }

    @Test fun `a blocked floor does not force repeated cancelled passes`() {
        state()
        put(item("row"))
        rotate()
        source.connection.use { lock ->
            lock.autoCommit = false
            lock.createStatement().use { it.execute("SELECT FROM $floors FOR UPDATE") }
            try {
                fun limited() = cleanupPass(source, 0, Duration.ofMillis(300), 100)
                assertTrue(limited().failure!!.startsWith("57014"))
                assertNull(limited().failure, "immediately retried the same blocked floor")
                assertNull(limited().id)
                assertTrue(scalar("SELECT last_error FROM $catalog").startsWith("57014"))
            } finally {
                lock.rollback()
            }
        }
        retryNow()
        repeat(5) { pass() }
        assertEquals("t", scalar("SELECT last_error IS NULL AND first_segment=write_segment FROM $catalog"))
        assertEquals("1/0/0/1", floor())
    }

    @Test fun `cancelling or killing the error handler rolls back the whole pass`() {
        state()
        put(item("retry"))
        rotate()
        db.execute("""
            CREATE FUNCTION refuse() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE EXCEPTION 'fold fault'; END $$;
            CREATE TRIGGER refuse BEFORE INSERT ON $latest FOR EACH ROW EXECUTE FUNCTION refuse();
            CREATE FUNCTION gate_error() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(78); RETURN NEW; END $$;
            CREATE TRIGGER gate_error BEFORE UPDATE ON jpgmq.topics FOR EACH ROW
                WHEN (NEW.last_error IS NOT NULL) EXECUTE FUNCTION gate_error()
        """)
        for (kill in listOf(false, true)) {
            source.connection.use { gate ->
                gate.autoCommit = false
                gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(78)") }
                source.connection.use { victim ->
                    val pid = victim.unwrap(PGConnection::class.java).backendPID
                    Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                        val call = tasks.submit { victim.createStatement().use { it.execute(MANUAL_PASS) } }
                        try {
                            waitForBlocker(gate)
                            assertEquals("t", scalar(if (kill) "SELECT pg_terminate_backend($pid,5000)" else "SELECT pg_cancel_backend($pid)"))
                            val error = assertThrows(ExecutionException::class.java) { call.get(5, SECONDS) }.cause as SQLException
                            assertEquals(if (kill) "57P01" else "57014", error.sqlState)
                        } finally {
                            gate.rollback()
                        }
                    }
                }
            }
            assertEquals("0/0/0/0", floor())
            assertEquals("t", scalar("SELECT fold_error IS NULL FROM $floors"))
            errors()
        }
        db.execute("DROP TRIGGER refuse ON $latest; DROP TRIGGER gate_error ON jpgmq.topics")
        steps(2)
        assertEquals("1/0/0/1", floor())
    }
}
