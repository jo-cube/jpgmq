package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

internal class CompactInspectionTest : CompactFixture() {
    @Test fun `inspection combines a retained leaf and open log exactly once with prints on or off`() {
        for (prints in listOf(true, false)) {
            val name = "prices_$prints"
            topic = create(TopicConfig(name, 1) {
                cleanupPolicy = CleanupPolicy.COMPACT
                keyLookup = prints
            })
            put(item("k", "old"), PublishRecord(topic, "k".toByteArray(), byteArrayOf(-1),
                listOf(Header("h", "v".toByteArray()))), item("b", null))
            rotate()
            steps()
            put(item("k", "new"), item("k", null))
            fun offsets(table: String) = db.query("SELECT \"offset\" FROM jpgmq.$table ORDER BY 1")
            assertEquals(listOf("1", "2", "3", "4"), offsets("messages_$name"))
            assertEquals(listOf("1", "3", "4"), offsets("messages_for_key('$name','k')"))
            assertEquals(emptyList<String>(), offsets("messages_for_key('$name','missing'::bytea,0)"))
            assertEquals(listOf("4"), offsets("latest_value('$name','k'::bytea)"))
            assertEquals("t", scalar("SELECT value_bytes IS NULL FROM jpgmq.latest_value('$name','k')"))
            assertEquals("""ff[["h","v"]]""", scalar(
                "SELECT encode(value_bytes,'hex')||headers::text FROM jpgmq.messages_$name WHERE headers IS NOT NULL",
            ))
            assertEquals("2", scalar("SELECT pending FROM jpgmq.compaction WHERE topic='$name' AND live_keys=2"))
            steps(3)
            assertEquals(listOf("1", "2", "3", "4"), offsets("messages_$name"))
        }
    }
}
