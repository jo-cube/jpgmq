package jpgmq

import org.flywaydb.core.Flyway
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.lang.reflect.InvocationTargetException
import java.sql.Connection
import java.sql.Statement
import javax.sql.DataSource
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.SQLException
import java.time.Duration

class CompactionBatchMigrationIntegrationTest {
    @ParameterizedTest @ValueSource(booleans=[false,true])
    fun `batch migration preserves ready recovery work and populated published bases`(published: Boolean) {
        TestDatabase().use { database ->
            val source=database.dataSource()
            Flyway.configure().dataSource(source).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("1").load().migrate()
            val topic=source.connection.use { connection ->
                connection.autoCommit=false
                Jpgmq.createTopic(connection,TopicConfig("existing",1,true,Duration.ofMillis(1))).also { connection.commit() }
            }
            Publisher(source,topic).publish(List(32) { PublishRecord(ByteArray(256) { it.toByte() },byteArrayOf((it%16).toByte())) })
            source.connection.use { connection -> connection.autoCommit=false
                StorageWindows.provision(connection,topic,1);connection.commit();StorageWindows.activate(connection,topic,1);connection.commit()
            }
            // Stage an old-format ready job, retaining the two original candidate identity columns.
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
            assertEquals(listOf("1","2"),database.query("SELECT version FROM jpgmq.flyway_schema_history WHERE type='SQL' ORDER BY installed_rank"))
            source.assertReleased()
        }
    }
    @Test fun `interrupted batch migration restores its original constraint before retry`() {
        TestDatabase().use { database ->
            val source=database.dataSource()
            Flyway.configure().dataSource(source).defaultSchema("jpgmq").schemas("jpgmq")
                .locations("classpath:jpgmq/db/migration").target("1").load().migrate()
            val broken=object : DataSource by source {
                override fun getConnection(): Connection {
                    val raw=source.connection
                    return object : Connection by raw {
                        override fun createStatement(): Statement {
                            val statement=raw.createStatement()
                            return Proxy.newProxyInstance(Statement::class.java.classLoader,arrayOf(Statement::class.java)) { _,method,args ->
                                if(method.name.startsWith("execute") && (args?.firstOrNull() as? String)?.contains("ADD CONSTRAINT compaction_state_check")==true)
                                    throw SQLException("interrupted candidate migration","08006")
                                try { method.invoke(statement,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
                            } as Statement
                        }
                    }
                }
            }
            assertThrows(org.flywaydb.core.api.FlywayException::class.java) { Jpgmq.initialize(broken) }
            assertEquals(listOf("topic_id","job_id","partition_id","record_offset","window_id"),database.query("SELECT column_name FROM information_schema.columns WHERE table_schema='jpgmq' AND table_name='compaction_candidates' ORDER BY ordinal_position"))
            assertEquals(listOf("1"),database.query("SELECT version FROM jpgmq.flyway_schema_history WHERE type='SQL' AND success"))
            val constraint=database.query("SELECT pg_get_constraintdef(oid) FROM pg_constraint WHERE conrelid='jpgmq.compaction_state'::regclass AND conname='compaction_state_check'").single()
            assertEquals("1000",Regex("source_records <= ([0-9]+)").find(constraint)!!.groupValues[1])
            Jpgmq.initialize(source)
            assertEquals(listOf("topic_id","job_id","partition_id","record_offset","window_id"),database.query("SELECT column_name FROM information_schema.columns WHERE table_schema='jpgmq' AND table_name='compaction_candidates' ORDER BY ordinal_position"))
            source.assertReleased()
        }
    }

    private fun contents(record: ConsumerRecord)=listOf(record.topicId,record.partition,record.offset,
        record.key?.toList(),record.value?.toList(),record.headers,record.appendedAt)
}
