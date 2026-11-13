package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.SQLException
import java.time.Duration

class CompactionSchemaIntegrationTest {
    @ParameterizedTest @ValueSource(booleans=[false,true])
    fun `fresh schema preserves ready and published recovery work across initialization`(published: Boolean) {
        TestDatabase().use { database ->
            val source=database.dataSource()
            Jpgmq.initialize(source)
            val topic=source.connection.use { connection ->
                connection.autoCommit=false
                Jpgmq.createTopic(connection,TopicConfig("existing", 1, true, compactionLag = Duration.ofMillis(1), tombstoneRetention = Duration.ofMillis(1))).also { connection.commit() }
            }
            Publisher(source,topic).publish(List(32) { PublishRecord(ByteArray(256) { it.toByte() },byteArrayOf((it%16).toByte())) })
            source.connection.use { connection -> connection.autoCommit=false
                StorageWindows.provision(connection,topic,1);connection.commit();StorageWindows.activate(connection,topic,1);connection.commit()
            }
            // A ready job must remain recoverable after application restart.
            val bytes=database.query("SELECT sum(octet_length(key)+octet_length(value)+octet_length(headers)) FROM jpgmq.topic_${topic.id}_w0").single().toLong()
            database.execute("""
                UPDATE jpgmq.compaction_state SET job_id=1,status='ready',window_id=0,partition_id=0,
                    start_offset=0,end_offset=32,target_offset=32,source_records=32,source_bytes=$bytes,winner_count=16;
                INSERT INTO jpgmq.compaction_candidates(topic_id,job_id,partition_id,record_offset,window_id)
                    SELECT ${topic.id},1,0,max(record_offset),0 FROM jpgmq.topic_${topic.id}_w0 GROUP BY key
            """.trimIndent())
            val job=CompactionJob(topic.id,1,0,0,0,32,32,32,bytes,16)
            if(published)source.connection.use { connection -> connection.autoCommit=false;assertTrue(Compaction.publish(connection,topic,job));connection.commit() }
            val before=PartitionReader(source,topic).use { it.read(0,0).records }
            Jpgmq.initialize(source)
            assertEquals(before.map(::contents),PartitionReader(source,topic).use { it.read(0,0).records }.map(::contents))
            assertEquals(listOf("16"),database.query("SELECT count(*) FROM jpgmq.compaction_candidates"))
            assertEquals(listOf("topic_id","job_id","partition_id","record_offset","window_id"),database.query("SELECT column_name FROM information_schema.columns WHERE table_schema='jpgmq' AND table_name='compaction_candidates' ORDER BY ordinal_position"))
            source.connection.use { connection -> connection.autoCommit=false
                assertEquals(!published,Compaction.publish(connection,topic,job));connection.commit()
                assertFalse(Compaction.publish(connection,topic,job));connection.rollback()
                connection.createStatement().use { it.executeUpdate("UPDATE jpgmq.compaction_state SET source_records=10000") };connection.rollback()
            }
            assertThrows(SQLException::class.java) { database.execute("UPDATE jpgmq.compaction_state SET source_records=10001") }
            assertThrows(SQLException::class.java) { database.execute("INSERT INTO jpgmq.compaction_candidates VALUES (${topic.id},999,0,100,0)") }
            assertEquals(listOf("1"),database.query("SELECT version FROM jpgmq.flyway_schema_history WHERE type='SQL' ORDER BY installed_rank"))
            source.assertReleased()
        }
    }
    private fun contents(record: ConsumerRecord)=listOf(record.topicId,record.partition,record.offset,
        record.key?.toList(),record.value?.toList(),record.headers,record.appendedAt)
}
