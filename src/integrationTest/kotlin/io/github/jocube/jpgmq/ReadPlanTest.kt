package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.postgresql.PGStatement
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Types
import java.time.Duration

internal class ReadPlanTest : StorageFixture() {
    @Test fun `only reads prepare early and disabled preparation stays disabled`() {
        for (threshold in listOf(0, 5)) {
            val driver = db.proxied(db.port) as PGSimpleDataSource
            driver.prepareThreshold = threshold
            val seen = mutableListOf<Int>()
            val probe = object : Intercept(driver) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    val pg = statement.unwrap(PGStatement::class.java)
                    if (statement.toString().startsWith("WITH me AS MATERIALIZED")) seen.add(pg.prepareThreshold)
                    else assertEquals(threshold, pg.prepareThreshold)
                    return statement.executeQuery()
                }
            }
            consumer(probe).use { it.poll(Duration.ZERO) }
            assertEquals(listOf(minOf(1, threshold)), seen)
        }
    }

    @Test fun `single message rows stay in memory at default work_mem`() {
        val log = "jpgmq.log_${topic.id}"
        db.execute("""
            INSERT INTO $log(partition_id,slot,base_offset,last_offset,bytes,keys,vals,key_prints)
            SELECT 0,0,n,n,1000,ARRAY[NULL::bytea],ARRAY[repeat('x',1000)::bytea],ARRAY[0]
            FROM generate_series(0,4999) n;
            UPDATE jpgmq.heads SET next_offset=5000 WHERE partition_id=0;
            ANALYZE $log
        """)
        val config = ConsumerConfig("plan") { autoOffsetReset = AutoOffsetReset.EARLIEST }
        val member = Membership(source, config, topic).join()
        fun temp() = scalar("SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()")
        val before = temp()
        for (budget in setOf(config.fetchMaxBytes, 4 * MIB)) {
            val limit = 1 + (budget - 1) / 1000
            source.connection.use { c ->
                val page = readPage(c, member, config.groupId, emptyMap(), 0, limit, budget)
                assertEquals(limit, page!!.rows)
                c.prepareStatement("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " + readSql(topic.id)).use { s ->
                    s.setLong(1, member.group)
                    s.setObject(2, member.id)
                    s.setObject(3, intArrayOf(), Types.ARRAY)
                    s.setObject(4, longArrayOf(), Types.ARRAY)
                    s.setObject(5, longArrayOf(), Types.ARRAY)
                    s.setInt(6, 0)
                    s.setInt(7, limit)
                    s.setInt(8, limit)
                    s.setInt(9, budget)
                    s.executeQuery().use { plan ->
                        while (plan.next()) {
                            val line = plan.getString(1)
                            assertFalse("temp " in line || "Disk:" in line, line)
                        }
                    }
                }
            }
            assertEquals(before, temp())
        }
    }
}
