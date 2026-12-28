package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.SQLException
import java.time.Instant
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

/** A fold and an emptied table at every point where a lookup could miss a message. */
internal class LookupRaceTest : CompactFixture() {
    private val ever = "'-infinity'"
    private fun functions(name: String, last: Long) = listOf(
        "message_at('$name',0,$last)", "latest_messages('$name',9)", "latest_messages('$name',9,0)",
        "messages_since('$name',$ever,9)", "messages_since('$name',$ever,9,0)", "offsets_for_times('$name',$ever)",
        "offsets_for_times('$name',$ever,0)", "messages_for_key('$name','b')", "messages_for_key('$name','b'::bytea,0)",
        "latest_value('$name','b')",
    )

    private fun last() = scalar("SELECT next_offset-1 FROM jpgmq.heads WHERE topic_id=${topic.id} AND partition_id=0").toLong()
    private fun emptied() = scalar("SELECT first_segment FROM $catalog").toLong()

    /** Two messages in a closed table that nobody has folded yet. */
    private fun closed(): Long {
        put(item("a"), item("b"))
        rotate()
        return last()
    }

    private fun offsets(call: String) = db.query("SELECT \"offset\" FROM jpgmq.$call WHERE \"offset\" IS NOT NULL").map { it.toLong() }

    private fun earliest() = Consumer(source, ConsumerConfig("time") { automaticCleanup = false }).use { c ->
        listOf(c.offsetsForTimes(mapOf(TopicPartition(topic, 0) to Instant.MIN)).values.single()!!.offset)
    }

    private fun assertComplete(call: String, last: Long, answer: List<Long>) {
        val expected = when {
            "offsets_for_times" in call -> listOf(last - 1)
            "'b'" in call || "message_at" in call -> listOf(last)
            else -> listOf(last - 1, last)
        }
        assertEquals(expected, answer.sorted(), call)
    }

    private fun <T> during(gate: Connection, call: () -> T, meanwhile: () -> Unit): T =
        Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
            val answer = tasks.submit<T> { call() }
            try {
                waitForBlocker(gate)
                meanwhile()
            } finally { gate.commit() }
            answer.get(5, SECONDS)
        }

    private fun gated(sql: String, action: (Connection) -> Unit) = source.connection.use { gate ->
        gate.autoCommit = false
        gate.createStatement().use { it.execute(sql) }
        action(gate)
    }

    @Test fun `a lookup that waits for the table being emptied finds its messages in latest`() {
        state()
        for (index in 0..functions("state", 0).size + 1) {
            val last = closed()
            val before = emptied()
            gated("LOCK TABLE ${log}_${before % 3} IN ACCESS EXCLUSIVE MODE") { cleaner ->
                val call = (functions("state", last) + "messages_state").getOrNull(index)
                val answer = during(cleaner, { if (call != null) offsets(call) else earliest() }) { cleaner.createStatement().use { s -> repeat(2) { s.execute(MANUAL_PASS) } } }
                assertEquals(before + 1, emptied())
                assertComplete(call ?: "offsets_for_times", last, answer)
            }
        }
    }

    // Replace the body in place. BEGIN ATOMIC callers already refer to this function by OID.
    private fun gateFindTopic(at: String) {
        val definition = scalar("SELECT pg_get_functiondef('jpgmq.find_topic'::regproc)")
        db.execute(definition.replace(at, "PERFORM pg_advisory_xact_lock(23); $at"))
    }

    @Test fun `a replacement during time lookup cannot answer for the old partition`() {
        state()
        val old = TopicPartition(topic, 0)
        gateFindTopic("SELECT * INTO topic")
        Consumer(source, ConsumerConfig("time") { automaticCleanup = false }).use { c ->
            gated("SELECT pg_advisory_xact_lock(23)") { gate ->
                val error = during(gate, {
                    assertThrows(SQLException::class.java) { c.offsetsForTimes(mapOf(old to Instant.EPOCH)) }
                }) {
                    db.execute("SELECT jpgmq.delete_topic('state')")
                    state()
                    put(item("new"))
                }
                assertTrue("state" in error.message!!, error.message)
            }
            val fresh = TopicPartition(topic, 0)
            assertEquals(0L, c.offsetsForTimes(mapOf(fresh to Instant.EPOCH))[fresh]?.offset)
        }
    }

    @Test fun `a fold and an emptied table after a lookup began do not hide its messages`() {
        state()
        gateFindTopic("RETURN topic;")
        for (index in functions("state", 0).indices) {
            val last = closed()
            val before = emptied()
            val call = functions("state", last)[index]
            gated("SELECT pg_advisory_xact_lock(23)") { gate ->
                val answer = during(gate, { offsets(call) }) {
                    steps() // Commit the fold while the lookup is waiting inside find_topic.
                    gate.createStatement().use { cleaner ->
                        // An ordinary pass can skip a busy leaf with NOWAIT. Acquire it
                        // after the lookup reached the gate, then empty it before release.
                        cleaner.execute("LOCK TABLE ${log}_${before % topic.slots} IN ACCESS EXCLUSIVE MODE")
                        cleaner.executeQuery(MANUAL_PASS).use { rows ->
                            assertTrue(rows.next())
                            assertEquals("empty 2 state", decodePass(rows.getArray(1)).done, call)
                        }
                    }
                }
                assertEquals(before + 1, emptied())
                assertComplete(call, last, answer)
            }
        }
    }

    @Test fun `no table is emptied between finding a time and reading from there`() {
        state()
        val last = closed()
        db.execute("""
            ALTER FUNCTION jpgmq.read_messages RENAME TO real_read_messages;
            CREATE FUNCTION jpgmq.read_messages(t jpgmq.topics, p integer[], s bigint[], n integer, b boolean)
            RETURNS SETOF jpgmq.message LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(24); RETURN QUERY SELECT * FROM jpgmq.real_read_messages(t,p,s,n,b); END $$
        """)
        val call = "messages_since('state',$ever,9)"
        gated("SELECT pg_advisory_xact_lock(24)") { gate ->
            val answer = during(gate, { offsets(call) }) {
                steps(2)
                assertEquals("${last + 1}/0", scalar("SELECT compacted_to||'/'||(SELECT first_segment FROM $catalog) FROM $floors"))
                assertEquals("${log}_0", scalar("SELECT blocked_on FROM $catalog"))
            }
            assertComplete(call, last, answer)
        }
    }

    @Test fun `an emptied time based table leaves the later messages and the search ends`() {
        val calls = { last: Long -> functions("events", last).filterNot { "'b'" in it } }
        for (index in 0..calls(0).size) {
            publish(3)
            rotate()
            publish(2)
            val first = emptied()
            expire(first.toInt())
            val last = last()
            gated("LOCK TABLE ${log}_${first % topic.slots} IN ACCESS EXCLUSIVE MODE") { cleaner ->
                val call = calls(last).getOrNull(index)
                val answer = during(cleaner, { if (call != null) offsets(call) else earliest() }) {
                    cleaner.createStatement().use { it.execute(MANUAL_PASS) }
                }
                assertEquals(first + 1, emptied())
                assertComplete(call ?: "offsets_for_times", last, answer)
                assertEquals("${last - 1}", scalar("SELECT first_offset FROM jpgmq.partitions WHERE topic='events' AND partition=0"))
            }
            // Leave only the open table for the next round.
            rotate()
            expire(first.toInt() + 1)
            assertEquals(topic.id, maintain(source))
        }
    }

    @Test fun `an older snapshot is refused by the functions and can mislead only the plain view`() {
        publish(2)
        state()
        val last = closed()
        for (level in listOf(Connection.TRANSACTION_REPEATABLE_READ, Connection.TRANSACTION_SERIALIZABLE)) {
            source.connection.use { c ->
                c.transactionIsolation = level
                for (call in functions("state", last)) {
                    val error = assertThrows(SQLException::class.java) { c.strings("SELECT * FROM jpgmq.$call") }
                    assertTrue("READ COMMITTED" in error.message!!, error.message)
                }
                assertEquals(listOf("1", "0"), c.strings("SELECT \"offset\" FROM jpgmq.latest_messages('events',9)"))
            }
        }
        source.connection.use { c ->
            c.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            c.autoCommit = false
            assertEquals("${last + 1}", c.strings("SELECT next_offset FROM jpgmq.heads WHERE topic_id=${topic.id}").single())
            steps(2)
            // The documented limit. Nothing in a plain view can notice this.
            assertEquals("0", c.strings("SELECT count(*) FROM jpgmq.messages_state").single())
            c.rollback()
            assertEquals("2", scalar("SELECT count(*) FROM jpgmq.messages_state"))
            // The documented remedy. The lock takes no snapshot, but keeps the table.
            closed()
            c.createStatement().use { it.execute("LOCK TABLE $log IN ACCESS SHARE MODE") }
            assertEquals("4", c.strings("SELECT count(*) FROM jpgmq.messages_state").single())
            steps(2)
            assertEquals("${log}_1", scalar("SELECT blocked_on FROM $catalog"))
            assertEquals("4", c.strings("SELECT count(*) FROM jpgmq.messages_state").single())
            c.rollback()
        }
    }

    @Test fun `a stable function around the plain view reads with the snapshot of its caller`() {
        state()
        closed()
        db.execute("""
            CREATE FUNCTION counted() RETURNS bigint STABLE LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(25); RETURN (SELECT count(*) FROM jpgmq.messages_state); END $$
        """)
        gated("SELECT pg_advisory_xact_lock(25)") { gate ->
            assertEquals("0", during(gate, { scalar("SELECT counted()") }) { steps(2) })
        }
        assertEquals("2", scalar("SELECT counted()"))
    }
}
