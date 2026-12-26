package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class CompactionFaultTest : CompactFixture() {
    private fun snapshot() = db.query("""
        SELECT row_to_json(t)::text FROM jpgmq.topics t WHERE id=${topic.id}
        UNION ALL SELECT row_to_json(f)::text FROM jpgmq.floors f
        UNION ALL SELECT row_to_json(h)::text FROM jpgmq.heads h WHERE topic_id=${topic.id}
        UNION ALL SELECT row_to_json(s)::text FROM jpgmq.segments s
        UNION ALL SELECT row_to_json(l)::text FROM $log l
        UNION ALL SELECT row_to_json(v)::text FROM $latest v ORDER BY 1
    """)

    private fun interruptStep() {
        val before = snapshot()
        for (kill in listOf(false, true)) {
            source.connection.use { c ->
                c.autoCommit = false
                c.createStatement().use { s ->
                    val pid = c.unwrap(org.postgresql.PGConnection::class.java).backendPID
                    s.executeQuery(MANUAL_PASS).use {
                        it.next()
                        assertEquals(topic.id, decodePass(it.getString(1)).id)
                    }
                    if (kill) {
                        assertEquals("t", scalar("SELECT pg_terminate_backend($pid,5000)"))
                        assertThrows(SQLException::class.java) { c.commit() }
                    } else {
                        assertThrows(SQLException::class.java) { s.execute("SELECT 1/0") }
                        c.rollback()
                    }
                }
            }
            assertEquals(before, snapshot())
        }
        val lost = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                statement.executeQuery().close()
                throw SQLException("Reply lost", "08006")
            }
        }
        assertThrows(SQLException::class.java) { maintain(lost) }
        assertNotEquals(before, snapshot())
        assertEquals("", scalar("SELECT coalesce(last_error,'') FROM $catalog"))
    }

    @Test fun `failure session death and reply loss at each transaction boundary`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        put(item("a", null), item("b"))
        due()
        repeat(6) { interruptStep() } // open, move, close, fold, observe, empty
        assertEquals("2/0/0/2", floor())
        assertEquals("0", scalar("SELECT count(*) FROM $log"))
        db.execute("UPDATE $latest SET compacted_at=now()-interval '2 days'")
        db.execute("UPDATE jpgmq.floors SET marker_seen_at=now()-interval '2 days'")
        interruptStep()
        assertEquals("2/1/0/1", floor())
        db.execute("UPDATE $latest SET appended_at=now()-interval '9 days'")
        interruptStep()
        assertEquals("2/1/2/0", floor())
    }

    @Test fun `uncommitted publisher stops closure and old worker cannot empty reused leaf`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        put(item("0"))
        source.connection.use { gate ->
            gate.autoCommit = false
            Publisher(source).use { it.publish(gate, listOf(item("1"))) }
            due()
            steps(2)
            assertEquals("partition 0", scalar("SELECT blocked_on FROM $catalog"))
            assertEquals("0/0/0/0", floor())
            assertEquals("1", scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NULL"))
            gate.commit()
        }
        wake()
        steps(3)
        assertEquals("2/0/0/2", floor())
        source.connection.use { late ->
            late.autoCommit = false
            late.createStatement().use { s ->
                s.execute("SELECT first_segment FROM $catalog")
                steps()
                repeat(2) {
                    put(item("k"))
                    rotate()
                    steps(2)
                }
                db.execute("UPDATE $latest SET appended_at=now()-interval '8 days'")
                steps()
                put(item("new"))
                s.execute(MANUAL_PASS)
                late.commit()
            }
        }
        assertEquals("4/0/4/0", floor())
        assertEquals("4", scalar("SELECT base_offset FROM ${log}_0"))
    }

    @Test fun `moving one head leaves its draining rows out of the closed prefix`() {
        topic = create(TopicConfig("draining", 2) { cleanupPolicy = CleanupPolicy.COMPACT })
        val records = (0..1).map { part ->
            item((0..100).first { murmur2("$it".toByteArray()) and 1 == part }.toString())
        }
        put(*records.toTypedArray())
        rotate()
        put(*records.toTypedArray())
        // Even with zero minimum lag a clock step back can turn a fold into a wait.
        db.execute("UPDATE $log SET appended_at=clock_timestamp()-interval '1 day'")
        source.connection.use { gate ->
            gate.autoCommit = false
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { it.publish(gate, listOf(records[0])) }
            due()
            repeat(2) {
                db.execute("UPDATE jpgmq.topics SET next_phase=0 WHERE id=${topic.id}")
                steps()
            }
            assertEquals(listOf("1", "2"), db.query(
                "SELECT segment FROM jpgmq.heads WHERE topic_id=${topic.id} ORDER BY partition_id",
            ))
            put(records[1])
            steps(2)
            wake()
            steps()
            assertEquals(listOf("1", "1"), db.query("SELECT compacted_to FROM $floors"))
            assertEquals("2", scalar("SELECT count(*) FROM $latest WHERE record_offset=0"))
            gate.commit()
        }
        repeat(10) {
            if (scalar("SELECT first_segment FROM $catalog") != "2") {
                wake()
                steps()
            }
        }
        assertEquals(listOf("3", "2"), db.query("SELECT compacted_to FROM $floors ORDER BY partition_id"))
        assertEquals("2", scalar("SELECT base_offset FROM $log"))
    }

    @Test fun `a queued reader survives a busy leaf while another topic makes progress`() {
        state()
        put(item("key"))
        rotate()
        steps()
        val other = create(TopicConfig("another", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        Publisher(source).use { it.publish(PublishRecord(other, byteArrayOf(), null)) }
        db.execute("UPDATE jpgmq.topics SET opened_at=now()-interval '9 days' WHERE id=${other.id}")
        source.connection.use { reader ->
            reader.autoCommit = false
            reader.createStatement().use { it.execute("SELECT FROM ${log}_0") }
            db.execute("UPDATE jpgmq.topics SET attempts=10, blocked_on='${log}_0' WHERE id=${topic.id}")
            source.connection.use { observer ->
                source.connection.use { queued ->
                    Executors.newVirtualThreadPerTaskExecutor().use { pool ->
                        val work = pool.submit<Long?> { maintain(source) }
                        observer.createStatement().use { s ->
                            eventually {
                                s.executeQuery("SELECT EXISTS (SELECT FROM pg_locks WHERE relation='${log}_0'::regclass " +
                                    "AND mode='AccessExclusiveLock' AND NOT granted)").use { it.next(); it.getBoolean(1) }
                            }
                        }
                        val later = pool.submit<Int> {
                            queued.createStatement().use { s ->
                                s.executeQuery("SELECT count(*) FROM jpgmq.messages_state").use { it.next(); it.getInt(1) }
                            }
                        }
                        observer.createStatement().use { s ->
                            eventually {
                                s.executeQuery("SELECT EXISTS (SELECT FROM pg_locks WHERE relation='${log}_0'::regclass " +
                                    "AND mode='AccessShareLock' AND NOT granted)").use { it.next(); it.getBoolean(1) }
                            }
                        }
                        assertEquals(other.id, maintain(source, topic.id))
                        assertEquals(topic.id, work.get(5, SECONDS))
                        assertEquals(1, later.get(5, SECONDS))
                    }
                }
            }
            assertEquals("${log}_0", scalar("SELECT blocked_on FROM $catalog"))
            reader.rollback()
        }
        wake()
        steps()
        assertEquals("0", scalar("SELECT count(*) FROM $log"))
    }

    @Test fun `two workers drain the same topic and a failed fold does not block a sibling`() {
        state()
        put(item("k"))
        rotate()
        db.execute("ALTER TABLE $latest RENAME TO unavailable")
        maintain(source)
        assertEquals("1", scalar("SELECT failures FROM $catalog"))
        val other = create(TopicConfig("healthy", 2) { cleanupPolicy = CleanupPolicy.COMPACT })
        Publisher(source).use { it.publish(PublishRecord(other, byteArrayOf(), null)) }
        db.execute("UPDATE jpgmq.topics SET opened_at=now()-interval '8 days' WHERE id=${other.id}")
        db.execute("ALTER TABLE jpgmq.unavailable RENAME TO latest_${topic.id}")
        val config = MaintenanceConfig { interval = Duration.ofMillis(20) }
        Maintenance(source, config).use {
            Maintenance(object : javax.sql.DataSource by source {}, config).use {
                eventually { scalar("SELECT first_segment FROM jpgmq.topics WHERE id=${other.id}") == "1" }
                wake()
                eventually { scalar("SELECT first_segment FROM $catalog") == "1" }
            }
        }
        assertEquals("1/0/0/1", floor())
    }
}
