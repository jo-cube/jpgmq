package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration

/** Every lookup against a plain recount of everything that was ever stored. */
@Timeout(60)
internal abstract class LookupCases(private val batch: Int) : CompactFixture() {
    private fun <T> List<T>.some(n: Int) = if (size <= n) this else List(n) { this[it * (size - 1) / (n - 1)] }

    // A plain recount. The cleaner's own marks only say how far it came.
    private fun Connection.kept(topic: Topic, emptied: Map<Int, Long>): List<Line> {
        val all = history(topic)
        if (!topic.compacted) return all.filter { it.n >= emptied.getValue(it.p) }
        val marks = strings("SELECT compacted_to||'/'||forgotten_to||'/'||expired_to FROM jpgmq.floors WHERE topic_id=${topic.id} ORDER BY partition_id")
            .map { row -> row!!.split('/').map { it.toLong() } }
        val last = all.filter { it.n < marks[it.p][0] }.groupBy { it.p to it.k }.mapValues { (_, same) -> same.last().n }
        return all.filter {
            val (folded, forgotten, expired) = marks[it.p]
            it.n >= folded || last[it.p to it.k] == it.n && it.n >= expired && (it.v != null || it.n >= forgotten)
        }
    }

    private fun Connection.check(topic: Topic, emptied: Map<Int, Long>) {
        val lines = kept(topic, emptied)
        val name = "'${topic.config.name}'"
        val partitions = 0 until topic.config.partitions
        val heads = strings("SELECT next_offset FROM jpgmq.heads WHERE topic_id=${topic.id} ORDER BY partition_id").map { it!!.toLong() }
        fun assertLines(expected: List<Line>, call: String) = assertEquals(expected.map { it.toString() }, messages(call), call)

        for (p in partitions) {
            val here = lines.filter { it.p == p }
            val edges = strings("SELECT base_offset FROM jpgmq.log_${topic.id} WHERE partition_id=$p ORDER BY last_offset").map { it!!.toLong() }
            val probes = (edges.some(5) + here.map { it.n }.some(5) + 0 + heads[p]).flatMap { it - 1..it + 1 }
            for (n in probes.filter { it >= 0 }.distinct()) assertLines(here.filter { it.n == n }, "message_at($name,$p,$n)")
            assertLines(emptyList(), "message_at($name,$p,${Long.MAX_VALUE})")
        }
        for (part in listOf(null) + partitions) {
            val here = lines.filter { part == null || it.p == part }
            val newest = here.sortedWith(compareBy<Line> { if (part == null) -it.at else 0 }.thenBy { it.p }.thenByDescending { it.n })
            for (amount in listOf(0, 1, 7, 501, 100_000)) {
                assertLines(newest.take(amount), "latest_messages($name,$amount,$part)")
            }
            val oldest = here.sortedWith(compareBy<Line> { if (part == null) it.at else 0 }.thenBy { it.p }.thenBy { it.n })
            val times = here.map { it.at }.distinct().sorted()
            for (at in (times.some(3).flatMap { listOf(it, it + 1) } + 0L + Long.MAX_VALUE / 2048).distinct()) {
                val wanted = timestamp(at)
                val since = oldest.filter { it.at >= at }
                for (amount in listOf(3, 600)) {
                    assertLines(since.take(amount), "messages_since($name,$wanted,$amount,$part)")
                }
                val first = partitions.filter { part == null || it == part }.map { p ->
                    since.firstOrNull { it.p == p }?.let { "$p/${it.n}/${it.at}" } ?: "$p//"
                }
                assertEquals(first, strings("""
                    SELECT concat(partition,'/',"offset",'/',(extract(epoch FROM time)*1000000)::bigint)
                    FROM jpgmq.offsets_for_times($name,$wanted,$part)
                """))
            }
            for (key in here.mapNotNull { it.k }.distinct().sorted().some(6) + "ffff") {
                val same = here.filter { it.k == key }
                assertLines(same, "messages_for_key($name,decode('$key','hex'),$part)")
                if (part == null) {
                    assertLines(same.groupBy { it.p }.map { it.value.last() }, "latest_value($name,decode('$key','hex'))")
                }
            }
        }
        assertEquals(lines.map { it.toString() }, messages("messages_${topic.config.name} ORDER BY partition,\"offset\""))
        assertEquals(partitions.map { p -> "${lines.count { it.p == p }}/${heads[p]}" },
            strings("SELECT messages||'/'||head FROM jpgmq.partitions WHERE topic=$name ORDER BY partition"))
        assertEquals("${lines.size}", strings("SELECT messages FROM jpgmq.topic_overview WHERE topic=$name").single())
        Consumer(source, ConsumerConfig("look") { automaticCleanup = false }).use { c ->
            val all = partitions.map { TopicPartition(topic, it) }
            val beginnings = c.beginningOffsets(all).let { found -> all.map { found.getValue(it) } }
            assertEquals(beginnings.map { "$it" },
                strings("SELECT first_offset FROM jpgmq.partitions WHERE topic=$name ORDER BY partition"))
            if (!topic.compacted) assertEquals(partitions.map { emptied[it] }, beginnings)
        }
    }

    private fun clean() = generateSequence { maintain(source) }.count()

    @ParameterizedTest
    @EnumSource(CleanupPolicy::class)
    fun `all lookups agree with a recount before and after every kind of cleanup`(policy: CleanupPolicy) {
        val topics = listOf(true, false).map { prints ->
            create(TopicConfig("t_$prints", 3) {
                cleanupPolicy = policy
                keyLookup = prints
                segments = 4
                retention = Duration.ofDays(1)
                deleteRetention = Duration.ZERO
            })
        }
        journal(topics)
        controlClock(topics)
        val emptied = mutableMapOf(0 to 0L, 1 to 0L, 2 to 0L)
        var number = 0
        fun write(t: Topic, from: Int, count: Int) {
            topic = t
            val input = List(count) {
                val i = from + it
                val key = when {
                    !t.compacted && i % 11 == 0 -> null
                    i % 7 == 0 -> byteArrayOf(-1, (i % 5).toByte())
                    else -> "k${i * 31 % 47}".toByteArray()
                }
                val value = when { i % 5 == 0 -> null; i % 13 == 0 -> byteArrayOf(-2, 0); else -> "v$i ü".toByteArray() }
                val headers = if (i % 9 == 0) listOf(Header("h", byteArrayOf(-1)), Header("n", "$i".toByteArray())) else emptyList()
                PublishRecord(t, key, value, headers, if (!t.compacted && i % 3 == 0) i / 3 % 2 else null)
            }
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { p ->
                // Several rows get the same time, also across partitions.
                input.chunked(batch).forEachIndexed { i, part ->
                    if (i % 3 == 0) db.execute("UPDATE clock SET at=at+interval '1 millisecond'")
                    p.publish(part)
                }
            }
        }
        fun everywhere(action: (Topic) -> Unit) = topics.forEach { topic = it; action(it) }
        val size = if (batch == 1) 30 else 1300
        source.connection.use { c ->
            everywhere { c.check(it, emptied) }
            everywhere { write(it, number, size) }
            number += size
            everywhere { c.check(it, emptied) }
            // Close the old segment. DELETE empties it, compaction folds, forgets, expires and empties it.
            val ends = c.history(topics[0]).groupBy { it.p }.mapValues { it.value.last().n + 1 }
            everywhere {
                rotate()
                expire(0)
                clean()
                assertEquals("1", scalar("SELECT first_segment FROM $catalog"))
            }
            if (policy == CleanupPolicy.DELETE) emptied.putAll(ends)
            everywhere { c.check(it, emptied) }
            db.execute("UPDATE clock SET at=now()-interval '2 hours'")
            everywhere { write(it, number, size) }
            number += size
            everywhere {
                // The other topic is due for folding and would come first.
                db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
                rotate()
                c.check(it, emptied)
            }
            // Folded, but a reader keeps the old table from being emptied.
            c.autoCommit = false
            everywhere { c.strings("SELECT count(*) FROM jpgmq.log_${it.id}") }
            everywhere { wake() }
            clean()
            everywhere {
                assertEquals("1", scalar("SELECT first_segment FROM $catalog"))
                assertEquals("0", scalar("""
                    SELECT count(*) FROM jpgmq.floors JOIN jpgmq.heads USING (topic_id,partition_id)
                    WHERE topic_id=${topic.id} AND compacted_to<segment_start
                """))
            }
            c.commit()
            c.autoCommit = true
            everywhere { c.check(it, emptied) }
            everywhere { write(it, number, size / 2) }
            everywhere { c.check(it, emptied) }
        }
    }
}

internal class LookupRowTest : LookupCases(1)

internal class LookupBatchTest : LookupCases(500) {
    @Test fun `mistakes are errors and never empty answers`() {
        state()
        put(item("a"))
        val now = "now()"
        val errors = mapOf(
            "42704" to listOf("message_at('nope',0,0)", "latest_messages('nope',1)", "messages_since('nope',$now,1)",
                "offsets_for_times('nope',$now)", "messages_for_key('nope','a')", "latest_value('nope','a')", "latest_messages(NULL,1)"),
            "22023" to listOf("message_at('state',1,0)", "message_at('state',-1,0)", "message_at('state',NULL,0)",
                "message_at('state',0,NULL)", "message_at('state',0,-1)", "latest_messages('state',-1)", "latest_messages('state',NULL)",
                "latest_messages('state',1,1)", "messages_since('state',$now,-1)", "messages_since('state',$now,1,1)",
                "messages_since('state',NULL,1)", "offsets_for_times('state',$now,1)", "offsets_for_times('state',NULL::timestamptz)",
                "search_times(jpgmq.find_topic('state',NULL),'{0,0}',ARRAY[$now])", "messages_for_key('state','a',1)", "messages_for_key('state','a',-1)"),
            "22004" to listOf("messages_for_key('state',NULL::text)", "latest_value('state',NULL::bytea)"),
        )
        for ((code, calls) in errors) for (call in calls) {
            val error = assertThrows(SQLException::class.java, { db.query("SELECT * FROM jpgmq.$call") }, call)
            assertEquals(code, error.sqlState, "$call ${error.message}")
        }
    }
}
