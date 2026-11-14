package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration

class TopicSemanticsIntegrationTest {
    @Test fun `separate clocks persist exactly and conflicting definitions are rejected`() = TestDatabase().use { db ->
        val ds = db.dataSource()
        Jpgmq.initialize(ds)
        val config = TopicConfig("state", 2, compacted = true, compactionLag = Duration.ofHours(1), tombstoneRetention = Duration.ofDays(7))
        val topic = transaction(ds) { Jpgmq.createTopic(it, config) }
        assertEquals(topic, transaction(ds) { Jpgmq.createTopic(it, config) })
        assertEquals(config, ds.connection.use { MaintenanceClaims.catalog(it, 0).single().topic.config })
        for (other in listOf(config.copy(compactionLag = Duration.ZERO), config.copy(tombstoneRetention = null))) {
            assertThrows(IllegalArgumentException::class.java) { transaction(ds) { Jpgmq.createTopic(it, other) } }
            assertThrows(IllegalArgumentException::class.java) { Publisher(ds, topic.copy(config = other)).publish(PublishRecord(byteArrayOf(1), byteArrayOf(2))) }
        }
        for (values in listOf("true, 1, 0, NULL", "false, NULL, 1, NULL", "true, NULL, -1, NULL", "true, NULL, 0, 0")) {
            assertThrows(SQLException::class.java) { db.execute("INSERT INTO jpgmq.topics(name,partition_count,compacted,retention_millis,compaction_lag_millis,tombstone_retention_millis) VALUES('invalid',1,$values)") }
        }
    }

    @Test fun `unlimited latest values and tombstones compact and source windows reclaim`() = TestDatabase().use { db ->
        val ds = db.dataSource()
        Jpgmq.initialize(ds)
        val topic = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("state", 2, compacted = true)) }
        val publisher = Publisher(ds, topic)
        // Explicit overrides intentionally scope the same binary key to two identities.
        publisher.publish(listOf(
            PublishRecord(byteArrayOf(1), byteArrayOf(9), partition = 0),
            PublishRecord(byteArrayOf(2), byteArrayOf(9), partition = 1),
            PublishRecord(null, byteArrayOf(9), partition = 0),
        ))
        transaction(ds) { StorageWindows.provision(it, topic, 1) }
        transaction(ds) { StorageWindows.activate(it, topic, 1) }
        assertTrue(ds.connection.use { maintenancePlan(it, topic, 0).compact })
        while (Compaction.compact(ds, topic) != null) { }
        assertEquals(listOf("0:1:null", "1:0:02"), db.query("SELECT partition_id||':'||record_offset||':'||coalesce(encode(value,'hex'),'null') FROM jpgmq.compacted_${topic.id} ORDER BY partition_id"))
        db.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()-interval '100 years'")
        assertEquals(0, TombstoneExpiration.expire(ds, topic, 0))
        assertTrue(ds.connection.use { maintenancePlan(it, topic, 0).reclaim })
        assertTrue(Retention.reclaim(ds, topic))
        PartitionReader(ds, topic).use { reader ->
            assertNull(reader.read(0, 0).records.single().value)
            assertArrayEquals(byteArrayOf(2), reader.read(1, 0).records.single().value)
        }
    }

    @Test fun `compaction lag and tombstone retention are independent eligibility gates`() = TestDatabase().use { db ->
        val ds = db.dataSource()
        Jpgmq.initialize(ds)
        val config = TopicConfig("state", 1, compacted = true, compactionLag = Duration.ofHours(1), tombstoneRetention = Duration.ofDays(7))
        val topic = transaction(ds) { Jpgmq.createTopic(it, config) }
        Publisher(ds, topic).publish(PublishRecord(null, byteArrayOf(1)))
        transaction(ds) { StorageWindows.provision(it, topic, 1) }
        transaction(ds) { StorageWindows.activate(it, topic, 1) }
        assertNull(Compaction.compact(ds, topic))
        db.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE state='sealed'")
        assertTrue(ds.connection.use { maintenancePlan(it, topic, 0).compact })
        assertNotNull(Compaction.compact(ds, topic))
        assertFalse(ds.connection.use { maintenancePlan(it, topic, 0).expirePartition != null })
        assertEquals(0, TombstoneExpiration.expire(ds, topic, 0))
        // Physical source lifetime is independent of the base tombstone's required age.
        assertTrue(Retention.reclaim(ds, topic))
        db.execute("UPDATE jpgmq.compacted_${topic.id} SET appended_at=clock_timestamp()-interval '8 days'")
        assertEquals(0, ds.connection.use { maintenancePlan(it, topic, 0).expirePartition })
        assertEquals(1, TombstoneExpiration.expire(ds, topic, 0))
    }

    @Test fun `zero compaction lag still waits for a physical seal at low volume`() = TestDatabase().use { db ->
        val ds = db.dataSource()
        Jpgmq.initialize(ds)
        val topic = transaction(ds) { Jpgmq.createTopic(it, TopicConfig("state", 1, compacted = true)) }
        Publisher(ds, topic).publish(PublishRecord(byteArrayOf(1), byteArrayOf(2)))
        db.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '14 minutes' WHERE topic_id=${topic.id}")
        assertNull(ds.connection.use { maintenancePlan(it, topic, 0).window })
        assertNull(Compaction.compact(ds, topic))
        db.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '16 minutes' WHERE topic_id=${topic.id}")
        val next = ds.connection.use { maintenancePlan(it, topic, 0).window }
        assertEquals(1L, next)
        transaction(ds) { StorageWindows.provision(it, topic, next!!) }
        transaction(ds) { StorageWindows.activate(it, topic, next!!) }
        assertNotNull(Compaction.compact(ds, topic))
        assertTrue(Retention.reclaim(ds, topic))
        PartitionReader(ds, topic).use { assertArrayEquals(byteArrayOf(1), it.read(0, 0).records.single().value) }
    }

    @Test fun `plain time rotation distinguishes short long and unlimited retention without payload growth`() = TestDatabase().use { db ->
        val ds = db.dataSource()
        Jpgmq.initialize(ds)
        val cases = listOf(
            Triple(TopicConfig("short", 1, retention = Duration.ofMillis(1)), "30 minutes", "2 hours"),
            Triple(TopicConfig("week", 1, retention = Duration.ofDays(7)), "2 hours", "3 hours"),
            Triple(TopicConfig("long", 1, retention = Duration.ofDays(365)), "23 hours", "25 hours"),
            Triple(TopicConfig("unlimited", 1), "23 hours", "25 hours"),
        )
        for ((config, before, after) in cases) {
            val topic = transaction(ds) { Jpgmq.createTopic(it, config) }
            Publisher(ds, topic).publish(PublishRecord(byteArrayOf(1)))
            db.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '$before' WHERE topic_id=${topic.id}")
            assertNull(ds.connection.use { maintenancePlan(it, topic, 0).window })
            db.execute("UPDATE jpgmq.storage_windows SET activated_at=clock_timestamp()-interval '$after' WHERE topic_id=${topic.id}")
            assertEquals(1L, ds.connection.use { maintenancePlan(it, topic, 0).window })
        }
    }

    private fun <T> transaction(ds: javax.sql.DataSource, action: (Connection) -> T): T = ds.connection.use { c ->
        c.autoCommit = false
        try { action(c).also { c.commit() } }
        catch (error: Throwable) { c.rollback(); throw error }
    }
}
