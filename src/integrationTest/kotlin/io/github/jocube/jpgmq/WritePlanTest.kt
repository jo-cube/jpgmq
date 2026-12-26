package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.time.Duration

internal class WritePlanTest : StorageFixture() {
    @ParameterizedTest
    @CsvSource("force_custom_plan,16", "force_generic_plan,16", "force_custom_plan,8192", "force_generic_plan,8192")
    fun `large writes use no temporary blocks at default work_mem`(mode: String, partitions: Int) {
        val target = create(TopicConfig("plan", partitions))
        // Observe the actual prepared statements including the gathered batch.
        db.executeAsAdmin("""
            ALTER ROLE ${db.name} SET session_preload_libraries='auto_explain';
            ALTER ROLE ${db.name} SET auto_explain.log_min_duration=0;
            ALTER ROLE ${db.name} SET auto_explain.log_parameter_max_length=0;
            ALTER ROLE ${db.name} SET auto_explain.log_level='notice';
            ALTER ROLE ${db.name} SET auto_explain.log_analyze=on;
            ALTER ROLE ${db.name} SET auto_explain.log_timing=off;
            ALTER ROLE ${db.name} SET auto_explain.log_buffers=on;
            ALTER ROLE ${db.name} SET plan_cache_mode='$mode'
        """)
        val driver = db.proxied(db.port) as PGSimpleDataSource
        driver.prepareThreshold = 1
        driver.socketTimeout = 30
        val probe = object : Intercept(driver) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val result = statement.executeQuery()
                val plan = statement.warnings.message!!
                assertTrue("Insert on" in plan, plan.take(150))
                plan.lineSequence().forEach { line ->
                    assertFalse("temp " in line || "Disk:" in line, line.take(200))
                }
                return result
            }
        }
        Publisher(probe, PublisherConfig {
            automaticCleanup = false
            linger = Duration.ofSeconds(10)
            batchSize = MAX_CALL_BYTES
        }).use { p ->
            val body = ByteArray(1000)
            val count = if (partitions == 16) 8000 else MAX_RECORDS
            val records = List(count) { PublishRecord(target, null, body, partition = it % partitions) }
            assertEquals(count, p.publish(records).size)
            val pending = records.map { p.send(it) }
            p.flush()
            assertEquals(2L * count / partitions - 1, pending.last().get().offset)
            probe.connection.use { c ->
                c.autoCommit = false
                val large = PublishRecord(topic, null, ByteArray(1_000_000), partition = 0)
                assertEquals(15L, p.publish(c, List(16) { large }).last().offset)
                c.commit()
            }
            assertEquals(3, probe.calls.get())
        }
        assertEquals("0", scalar("SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()"))
    }
}
