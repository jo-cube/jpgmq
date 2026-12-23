package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.SQLException
import java.time.Duration

internal class CompactTopicTest : StorageFixture() {
    @Test fun `only compacted topics have floors and latest and all settings survive reopen`() {
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.floors"))
        assertEquals("t", scalar("SELECT to_regclass('jpgmq.latest_${topic.id}') IS NULL"))
        fun config(change: TopicConfig.Options.() -> Unit = {}) = TopicConfig("state", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            minCompactionLag = Duration.ofMillis(1)
            maxCompactionLag = Duration.ofMillis(20)
            minCleanableDirtyRatio = 0.2
            deleteRetention = Duration.ZERO
            change()
        }
        source.connection.use { c ->
            c.autoCommit = false
            val first = Jpgmq.createTopic(c, config())
            c.rollback()
            assertEquals("t", scalar("SELECT to_regclass('jpgmq.latest_${first.id}') IS NULL"))
        }
        topic = create(config())
        assertEquals(topic, create(config()))
        assertEquals("2", scalar("SELECT count(*) FROM jpgmq.floors WHERE compacted_to+forgotten_to+expired_to+live_keys=0"))
        for (different in listOf(
            config { cleanupPolicy = CleanupPolicy.COMPACT_DELETE },
            config { minCompactionLag = Duration.ZERO },
            config { maxCompactionLag = Duration.ofDays(1) },
            config { minCleanableDirtyRatio = 1.0 },
            config { deleteRetention = Duration.ofDays(1) },
        )) assertThrows(IllegalArgumentException::class.java) { create(different) }
    }

    @Test fun `key routing is mandatory before admission or allocation for every publisher`() {
        for (policy in listOf(CleanupPolicy.COMPACT, CleanupPolicy.COMPACT_DELETE)) {
            topic = create(TopicConfig(policy.name, 1) { cleanupPolicy = policy })
            val k = byteArrayOf()
            val valid = PublishRecord(topic, null, k)
            source.connection.use { c ->
                c.autoCommit = false
                Publisher(source).use { publisher ->
                    for (bad in listOf(PublishRecord(topic, k), PublishRecord(topic, k, k, partition = 0),
                        PublishRecord(topic, k, partition = 0))) {
                        fun refused(call: () -> Unit) {
                            val failure = assertThrows(PublicationException::class.java, call)
                            assertEquals(PublicationOutcome.NOT_COMMITTED, failure.outcome)
                        }
                        refused { publisher.publish(listOf(valid, bad)) }
                        refused { publisher.publish(c, listOf(valid, bad)) }
                        refused { publisher.send(bad) }
                    }
                    assertEquals(0L, publisher.publish(c, listOf(valid)).single().offset)
                    c.commit()
                    publisher.publish(PublishRecord(topic, k, k))
                }
            }
            val log = "jpgmq.log_${topic.id}"
            assertEquals("23514", assertThrows(SQLException::class.java) {
                db.execute("UPDATE $log SET keys=ARRAY[NULL]::bytea[]")
            }.sqlState)
            assertEquals(listOf("t", "f"), db.query("SELECT vals[1] IS NULL FROM $log ORDER BY last_offset"))
            Consumer(source, ConsumerConfig("no")).use { c ->
                val error = assertThrows(IllegalArgumentException::class.java) { c.subscribe(topic) }
                assertTrue("compacted" in error.message!!)
            }
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.groups"))
        }
    }
}
