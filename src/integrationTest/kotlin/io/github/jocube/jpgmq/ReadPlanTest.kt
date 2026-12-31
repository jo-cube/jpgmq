package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.postgresql.PGStatement
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.Types
import java.time.Duration

internal open class ReadPlanTest : StorageFixture() {
    @org.junit.jupiter.api.Test
    fun `a new group after analyze does not rescan its locked assignments for every update`() {
        val large = create(TopicConfig("large", 512))
        repeat(4) { Membership(source, ConsumerConfig("old$it"), listOf(large)).join() }
        db.execute("ANALYZE jpgmq.assignments")
        val member = Membership(source, ConsumerConfig("fresh"), listOf(large)).join()
        source.connection.use { c ->
            c.autoCommit = false
            c.prepareStatement("EXPLAIN (ANALYZE, TIMING OFF) $sharingSql").use { s ->
                s.setObject(1, LongArray(512) { large.id }, Types.ARRAY)
                s.setObject(2, IntArray(512) { it }, Types.ARRAY)
                s.setArray(3, c.createArrayOf("uuid", Array(512) { member.id }))
                s.setArray(4, c.createArrayOf("uuid", arrayOfNulls<java.util.UUID>(512)))
                s.setLong(5, member.group)
                s.executeQuery().use { plan ->
                    while (plan.next()) {
                        val line = plan.getString(1)
                        if ("Rows Removed by Join Filter" in line) assertTrue(line.substringAfterLast(' ').toLong() < 512 * 32, line)
                    }
                }
            }
            c.rollback()
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `only reads prepare early and disabled preparation stays disabled`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        for (threshold in listOf(0, 5)) {
            val driver = db.proxied(db.port) as PGSimpleDataSource
            driver.prepareThreshold = threshold
            val seen = mutableListOf<Int>()
            val probe = object : Intercept(driver) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    val pg = statement.unwrap(PGStatement::class.java)
                    if ("WITH me AS MATERIALIZED" in statement.toString()) seen.add(pg.prepareThreshold)
                    else assertEquals(threshold, pg.prepareThreshold)
                    return statement.executeQuery()
                }
            }
            consumer(probe).use { it.poll(Duration.ZERO) }
            assertEquals(listOf(minOf(1, threshold)), seen)
        }
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `single message rows stay in memory at default work_mem`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        val log = "jpgmq.log_${topic.id}"
        db.execute("""
            INSERT INTO $log(partition_id,slot,base_offset,last_offset,bytes,keys,vals,key_prints)
            SELECT 0,0,n,n,1000,ARRAY['k'::bytea],ARRAY[repeat('x',1000)::bytea],ARRAY[0]
            FROM generate_series(0,4999) n;
            UPDATE jpgmq.heads SET next_offset=5000 WHERE topic_id=${topic.id} AND partition_id=0;
            ANALYZE $log
        """)
        val config = ConsumerConfig("plan") { autoOffsetReset = AutoOffsetReset.EARLIEST }
        val member = Membership(source, config, subscription).join()
        fun temp() = scalar("SELECT temp_bytes FROM pg_stat_database WHERE datname=current_database()")
        val before = temp()
        for (budget in setOf(config.fetchMaxBytes, 4 * MIB)) {
            val limit = 1 + (budget - 1) / 1000
            source.connection.use { c ->
                // Keep the poll's transaction-local planner settings for EXPLAIN.
                c.autoCommit = false
                val page = readPage(c, member, config.groupId, emptyMap(), ReadGroup(subscription, true), limit, budget)
                assertEquals(limit, page!!.rows)
                c.prepareStatement("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF) " +
                    ReadGroup(subscription, true).sql).use { s ->
                    s.setLong(1, member.group)
                    s.setObject(2, member.id)
                    s.setObject(3, longArrayOf(), Types.ARRAY)
                    s.setObject(4, longArrayOf(), Types.ARRAY)
                    s.setInt(5, 0)
                    s.setInt(7, limit)
                    s.setInt(6, limit)
                    s.setInt(8, budget)
                    s.executeQuery().use { plan ->
                        while (plan.next()) {
                            val line = plan.getString(1)
                            assertFalse("temp " in line || "Disk:" in line, line)
                        }
                    }
                }
                c.rollback()
            }
            assertEquals(before, temp())
        }
    }
}
