package io.github.jocube.jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

internal class UpgradeTest : CompactFixture() {
    @Test fun `open handles keep working across additive DDL`() {
        state()
        val partition = TopicPartition(topic, 0)
        oneSlot(source).use { app ->
            Maintenance(source, MaintenanceConfig { interval = Duration.ofMillis(50) }).use {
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
                        val migration = Flyway.configure().dataSource(source).schemas("jpgmq")
                            .locations("classpath:jpgmq/db/migration", "classpath:upgrade").load()
                        assertEquals(1, migration.migrate().migrationsExecuted)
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
                ALTER TABLE jpgmq.topics DROP CONSTRAINT topics_${column}_check;
                UPDATE jpgmq.topics SET $column='$value' WHERE name='$name'
            """)
            val error = assertThrows(IllegalStateException::class.java) { Jpgmq.openTopic(source, name) }
            assertEquals("Topic $name uses unknown $column '$value'. Upgrade jpgmq.", error.message)
        }
    }
}
