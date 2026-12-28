package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS

internal class CleanupPlanTest : CompactFixture() {
    @Test fun `the first automatic pass and report never compile even without statistics`() {
        state()
        repeat(4) { create(TopicConfig("other$it", 2)) }
        put(item("first"))
        due()
        assertEquals("0", scalar("SELECT count(*) FROM pg_stats WHERE schemaname='jpgmq' AND tablename='topics'"))
        val plan = db.query("EXPLAIN SELECT * FROM jpgmq.cleanup").first()
        assertTrue(plan.substringAfter("..").substringBefore(' ').toDouble() < 100_000, plan)
        db.executeAsAdmin("""
            ALTER ROLE ${db.name} SET jit=on;
            ALTER ROLE ${db.name} SET jit_above_cost=0;
            ALTER ROLE ${db.name} SET session_preload_libraries='auto_explain';
            ALTER ROLE ${db.name} SET auto_explain.log_min_duration=0;
            ALTER ROLE ${db.name} SET auto_explain.log_level='notice';
            ALTER ROLE ${db.name} SET auto_explain.log_nested_statements=on;
            ALTER ROLE ${db.name} SET auto_explain.log_analyze=on
        """)
        val probe = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val result = statement.executeQuery()
                val plans = generateSequence(statement.warnings) { it.nextWarning }.mapNotNull { it.message }.toList()
                assertTrue(plans.any { "cost=" in it }, statement.toString())
                plans.forEach { assertFalse("JIT:" in it, it.take(160)) }
                return result
            }
        }
        val worker = CleanupSchedule()
        worker.run(probe, null)
        assertEquals(2, probe.calls.get())
        assertEquals("1", scalar("SELECT write_segment FROM $catalog"))
        repeat(3) {
            db.execute("UPDATE jpgmq.cleanup_clock SET rest_until='-infinity'")
            worker.run(probe, null)
        }
        assertEquals("1", scalar("SELECT compacted_to FROM $floors"))
    }

    @ParameterizedTest @ValueSource(strings = ["error", "cancel", "disconnect"])
    fun `a broken report leaves the pass committed and the next pass runnable`(fault: String) {
        publish()
        due()
        db.execute("""
            CREATE FUNCTION fail_report() RETURNS boolean LANGUAGE plpgsql AS $$
            BEGIN
                PERFORM pg_advisory_xact_lock(82);
                RAISE insufficient_privilege;
            END $$;
            ALTER VIEW jpgmq.cleanup RENAME TO real_cleanup;
            CREATE VIEW jpgmq.cleanup AS SELECT * FROM jpgmq.real_cleanup WHERE (SELECT fail_report())
        """)
        val warnings = mutableListOf<String>()
        val worker = CleanupSchedule(warn = warnings::add)
        val pool = Intercept(source)
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(82)") }
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                val pass = tasks.submit<Long> { worker.run(pool, null) }
                try {
                    waitForBlocker(gate)
                    assertEquals("1", scalar("SELECT write_segment FROM $catalog"))
                    assertEquals("t", scalar("SELECT isfinite(reported_at) FROM jpgmq.cleanup_clock"))
                    if (fault != "error") {
                        val action = if (fault == "cancel") "pg_cancel_backend(pid)" else "pg_terminate_backend(pid,5000)"
                        assertEquals("t", scalar("""
                            SELECT $action FROM pg_locks WHERE locktype='advisory' AND objid=82
                              AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT granted
                        """))
                    }
                } finally {
                    gate.rollback()
                }
                pass.get(5, SECONDS)
            }
        }
        assertTrue(warnings.single().contains("jpgmq.cleanup"))
        db.execute("UPDATE jpgmq.cleanup_clock SET rest_until='-infinity'")
        worker.run(pool, null)
        assertEquals("1", scalar("SELECT min(segment) FROM jpgmq.heads"))
        assertEquals(3, pool.calls.get())
    }
}
