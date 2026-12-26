package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.util.HexFormat
import java.util.Random

internal class InspectionTest : StorageFixture() {
    @Test fun `binary null empty repeated and escaped fields are exact`() {
        val bytes = ByteArray(256) { it.toByte() }
        val hex = HexFormat.of().formatHex(bytes)
        val headers = listOf(Header("名前\u0000🙂", bytes), Header("a", byteArrayOf()), Header("a", byteArrayOf(-1)))
        // Leave a minute on both sides. The server's clock can be set while the test runs.
        val before = scalar("SELECT clock_timestamp()-interval '1 minute'")
        Publisher(source).use { p ->
            p.publish(listOf(
                PublishRecord(topic, bytes, bytes, headers, 0),
                PublishRecord(topic, byteArrayOf(), null, partition = 0),
                PublishRecord(topic, null, byteArrayOf(), partition = 0),
                PublishRecord(topic, "two".toByteArray(), byteArrayOf(-1), partition = 0),
            ))
            p.publish(PublishRecord(topic, null, null, partition = 1))
        }
        val view = "jpgmq.messages_events"
        assertEquals("5", scalar("SELECT count(*) FROM $view WHERE time BETWEEN '$before' AND clock_timestamp()+interval '1 minute'"))
        assertEquals("t", scalar("SELECT headers IS NULL FROM jpgmq.log_${topic.id} WHERE partition_id=1"))
        assertEquals("1", scalar("""
            SELECT count(*) FROM $view WHERE key IS NULL AND value IS NULL
            AND encode(key_bytes, 'hex')='$hex' AND encode(value_bytes,'hex')='$hex'
        """))
        assertEquals("""[["名前\u0000🙂",{"hex":"$hex"}],["a",""],["a",{"hex":"ff"}]]""",
            scalar("SELECT headers::text FROM $view WHERE headers IS NOT NULL"))
        assertEquals("1", scalar("SELECT count(*) FROM $view WHERE key='' AND value_bytes IS NULL"))
        assertEquals("1", scalar("SELECT count(*) FROM $view WHERE key_bytes IS NULL AND value=''"))
        assertEquals("1", scalar("SELECT count(*) FROM $view WHERE key='two' AND value IS NULL AND value_bytes IS NOT NULL"))
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_for_key('events',decode('$hex','hex'))"))
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_for_key('events','')"))
    }

    @Test fun `lookup compares full keys on all hits and can limit partition`() {
        val other = create(TopicConfig("X.y", 2) {
            keyLookup = false
            compression = Compression.OFF
        })
        Publisher(source).use { p ->
            for (t in listOf(topic, other)) {
                for (i in 0..1) p.publish(PublishRecord(t, "a".toByteArray(), "🙂".toByteArray(), partition = i))
                p.publish(PublishRecord(t, "b".toByteArray(), null, partition = 0))
                if (t.config.keyLookup) {
                    db.execute("""
                        UPDATE jpgmq.log_${t.id} SET key_prints = (
                          SELECT key_prints FROM jpgmq.log_${t.id} WHERE partition_id=0 AND base_offset=0
                        ) WHERE base_offset=1
                    """)
                } else {
                    assertEquals("3", scalar("SELECT count(*) FROM jpgmq.log_${t.id} WHERE key_prints IS NULL"))
                    assertEquals("e", scalar("SELECT attstorage FROM pg_attribute WHERE attrelid='jpgmq.log_${t.id}_0'::regclass AND attname='vals'"))
                }
                val f = "jpgmq.messages_for_key('${t.config.name}', 'a'"
                assertEquals(listOf("🙂", "🙂"), db.query("SELECT value FROM $f)"))
                assertEquals("1", scalar("SELECT partition FROM $f,1)"))
            }
        }
        assertEquals("3", scalar("""SELECT count(*) FROM jpgmq."messages_X.y"""".trimIndent()))
    }

    @Test fun `CRC32C signed bits agree with server and long names cannot collide`() {
        val rng = Random(42)
        val prefix = "a".repeat(248)
        Publisher(source).use { p ->
            for (suffix in listOf("A", "B")) {
                val t = create(TopicConfig(prefix + suffix, 1))
                val records = List(500) { PublishRecord(t, ByteArray(it).also(rng::nextBytes), null) }
                p.publish(records)
                val name = "messages_" + prefix.take(53 - t.id.toString().length) + "$" + t.id
                assertEquals("500", scalar("SELECT count(*) FROM jpgmq.\"$name\""))
                assertEquals("500", scalar("""
                    SELECT count(*) FROM jpgmq.log_${t.id}, unnest(keys,key_prints) u(k,print)
                    WHERE crc32c(k) = (print::bigint & 4294967295)
                """))
            }
        }
    }

    @Test fun `headers distinguish text from bytes without doubling ordinary values`() {
        val fields = listOf(
            Header("type", "application/json".toByteArray()),
            Header("q\"\\", "🙂\"\\\n".toByteArray()),
            Header("bin", byteArrayOf(-61, 40)),
            Header("bin", byteArrayOf(65, 0)),
            Header("bin", """{"hex":"4100"}""".toByteArray()),
        )
        Publisher(source).use { p ->
            p.publish(PublishRecord(topic, null, null, headers = fields))
            assertEquals(
                """[["type","application/json"],["q\"\\","🙂\"\\\u000a"],["bin",{"hex":"c328"}],["bin",{"hex":"4100"}],["bin","{\"hex\":\"4100\"}"]]""",
                scalar("SELECT headers::text FROM jpgmq.messages_events"),
            )
            val text = ByteArray(800000) { 65 }
            p.publish(PublishRecord(topic, null, null, headers = listOf(Header("x", text))))
            assertEquals("800010", scalar("SELECT max(octet_length(headers::text)) FROM jpgmq.messages_events"))
        }
    }
}
