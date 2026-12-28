package io.github.jocube.jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

internal class UpgradeTest : CompactFixture() {
    private fun migrateToNextVersion() {
        val migration = Flyway.configure().dataSource(source).schemas("jpgmq")
            .locations("classpath:jpgmq/db/migration", "classpath:upgrade").load()
        assertEquals(1, migration.migrate().migrationsExecuted)
    }

    @Test fun `a fresh client starts and exchanges messages after a newer release migrates`() {
        state()
        put(item("before"))
        migrateToNextVersion()

        Jpgmq.initialize(source)
        topic = Jpgmq.openTopic(source, "state")
        assertEquals(1L, put(item("after")).single().offset)
        consumer().use { reader ->
            val batch = reader.poll(Duration.ZERO)
            assertEquals(listOf("before", "after"), batch.map { it.value!!.decodeToString() })
            reader.commit(batch)
            assertEquals(2L, reader.committed(TopicPartition(topic, 0)))
        }
    }

    @Test fun `open handles keep working across additive DDL`() {
        state()
        val partition = TopicPartition(topic, 0)
        oneSlot(source).use { app ->
            Maintenance(app, MaintenanceConfig { interval = Duration.ofMillis(50) }).use {
                Publisher(app, PublisherConfig { automaticCleanup = false }).use { writer ->
                    consumer(app).use { reader ->
                        fun round(offset: Long) {
                            assertEquals(offset, writer.publish(item("key")).offset)
                            val batch = reader.poll(Duration.ZERO)
                            assertEquals(offset, batch.single().offset)
                            reader.commit(batch)
                            assertEquals(offset + 1, reader.committed(partition))
                            due()
                            eventually { scalar("SELECT compacted_to FROM $floors").toLong() == offset + 1 }
                        }
                        round(0)
                        // V2 alters every table in catalog order. Take the only client connection
                        // between cleanup passes so DDL cannot deadlock with a pass in progress.
                        app.connection.use { migrateToNextVersion() }
                        assertEquals("0", scalar("""
                            SELECT count(*) FROM pg_tables t WHERE schemaname='jpgmq' AND tablename<>'flyway_schema_history'
                            AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid=('jpgmq.'||t.tablename)::regclass AND attname='target')
                        """))
                        round(1)
                        assertEquals(1L, reader.offsetsForTimes(mapOf(partition to Instant.EPOCH))[partition]?.offset)
                        reader.seekToBeginning(partition)
                        assertEquals(1L, reader.poll(Duration.ZERO).single().offset)
                    }
                }
            }
        }
        Jpgmq.initialize(source)
        assertEquals(topic, Jpgmq.openTopic(source, topic.config.name))
    }

    @Test fun `each live setting changes between publication and acknowledgement`() {
        state()
        val changes = listOf(
            "retention_millis=172800000", "delete_retention_millis=0",
            "min_compaction_lag_millis=100", "max_compaction_lag_millis=60000",
            "min_cleanable_dirty_ratio=0.75", "cleanup_policy='COMPACT_DELETE'",
            "max_message_bytes=2097152", "max_message_bytes=1024", "cleanup_policy='COMPACT'",
        )
        Maintenance(source, MaintenanceConfig { interval = Duration.ofMillis(30) }).use {
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                consumer().use { reader ->
                    for ((i, sql) in changes.withIndex()) {
                        val start = 2L * i
                        assertEquals(start, writer.publish(item("first$i")).offset)
                        val batch = reader.poll(Duration.ZERO)
                        assertEquals(start, batch.single().offset)
                        // Hold an append and an unacknowledged delivery across the owner's UPDATE.
                        source.transaction { c ->
                            assertEquals(start + 1, writer.publish(c, listOf(item("second$i"))).single().offset)
                            db.execute("UPDATE jpgmq.topics SET $sql WHERE id=${topic.id}")
                        }
                        val updated = Jpgmq.openTopic(source, "state")
                        assertEquals(topic, updated)
                        val part = TopicPartition(updated, 0)
                        reader.commit(batch)
                        val next = reader.poll(Duration.ZERO)
                        assertEquals(start + 1, next.single().offset)
                        reader.commit(next)
                        assertEquals(start + 2, reader.committed(part))
                        due()
                        eventually { scalar("SELECT compacted_to FROM $floors").toLong() == start + 2 }
                        assertEquals("t", scalar("SELECT ($sql) AND last_error IS NULL FROM $catalog"))
                    }
                    assertEquals(2 * changes.size, scalar("SELECT count(*) FROM $latest").toInt())
                }
            }
        }
    }

    @Test fun `maintenance accepts new fields in any order and quoted diagnostics`() {
        val message = "23514 line, \"quoted\" {NULL} \\ \n2"
        db.execute("""
            CREATE OR REPLACE PROCEDURE jpgmq.maintain(after_id bigint, goal_ms integer, automatic boolean, OUT result text[])
            LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET jit = off AS $$
            BEGIN result := ARRAY['new',NULL,'report','true','id','7','failure','$message','ticket','42','extra','unknown']; END $$;
            CREATE OR REPLACE PROCEDURE jpgmq.cleanup_report(OUT diagnostics text[])
            LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, pg_temp SET jit = off AS $$
            BEGIN diagnostics := ARRAY['$message','NULL','']; END $$
        """)
        val reply = cleanupPass(source, 0, DEFAULT_REQUEST_TIMEOUT, 250)
        assertEquals(7L, reply.id)
        assertEquals(message, reply.failure)
        assertEquals(42L, reply.ticket)
        assertTrue(reply.report)
        assertEquals(listOf(message, "NULL", ""), cleanupReport(source, DEFAULT_REQUEST_TIMEOUT))
    }

    @Test fun `unknown settings identify the topic value and required upgrade`() {
        for ((column, value) in listOf("partitioner" to "FUTURE_HASH", "compression" to "FUTURE_CODEC", "cleanup_policy" to "TIERED")) {
            val name = "future_$column"
            create(TopicConfig(name, 1))
            db.execute("""
                ALTER TABLE jpgmq.topics DISABLE TRIGGER guard_topic;
                ALTER TABLE jpgmq.topics DROP CONSTRAINT topics_${column}_check;
                UPDATE jpgmq.topics SET $column='$value' WHERE name='$name';
                ALTER TABLE jpgmq.topics ENABLE TRIGGER guard_topic
            """)
            val error = assertThrows(IllegalStateException::class.java) { Jpgmq.openTopic(source, name) }
            assertEquals("Topic $name uses unknown $column '$value'. Upgrade jpgmq.", error.message)
        }
    }
}
