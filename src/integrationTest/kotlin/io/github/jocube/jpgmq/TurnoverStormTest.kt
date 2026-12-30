package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.EnumSource
import org.postgresql.ds.PGSimpleDataSource
import java.time.Duration.ZERO

// Run alongside the concurrent rounds in the Storm job, with deterministic plan reuse.
internal class TurnoverStormTest : StorageFixture() {
    @ParameterizedTest
    @CsvSource("DELETE,1", "DELETE,4", "COMPACT,1", "COMPACT,4")
    fun `a cached poll never walks a refilled segment`(policy: CleanupPolicy, count: Int) {
        val topics = List(count) { create(TopicConfig("ring$it", 1) { cleanupPolicy = policy; segments = 3 }) }
        val driver = db.proxied(db.port) as PGSimpleDataSource
        driver.options = "-c plan_cache_mode=force_generic_plan"
        oneSlot(driver).use { pool ->
            fun scans(): Long = pool.connection.use { c ->
                c.strings("SELECT pg_stat_force_next_flush()")
                c.strings("""
                    SELECT coalesce(sum(seq_tup_read),0) FROM pg_stat_user_tables
                    WHERE schemaname='jpgmq' AND relname ~ '^(log_|latest_)'
                """).single()!!.toLong()
            }
            Consumer(pool, ConsumerConfig("ring") {
                autoOffsetReset = AutoOffsetReset.EARLIEST
                fetchMaxBytes = 8 * MIB
                automaticCleanup = false
            }).use { reader ->
                reader.subscribe(topics)
                repeat(9) { turn ->
                    val slot = turn % 3
                    val start = turn * 32
                    // Plan on this same session between TRUNCATE and the first insert.
                    db.execute("ANALYZE " + topics.joinToString { "jpgmq.log_${it.id}_$slot" })
                    assertTrue(reader.poll(ZERO).isEmpty())
                    db.execute(topics.joinToString("\n") { t -> """
                        INSERT INTO jpgmq.log_${t.id}(partition_id,slot,base_offset,last_offset,bytes,keys,vals,key_prints)
                        SELECT 0,$slot,n,n,64,ARRAY[n::text::bytea],ARRAY['v'::bytea],ARRAY[0]
                        FROM generate_series($start,$start+31) n;
                        UPDATE jpgmq.heads SET next_offset=$start+32 WHERE topic_id=${t.id};
                    """ })
                    fun checkPage() {
                        val before = scans()
                        val batch = reader.poll(ZERO)
                        assertEquals(32 * count, batch.size)
                        assertEquals(0L, scans() - before, "sequential row visits on turn $turn")
                        for (t in topics) assertEquals((start until start + 32).map { it.toLong() },
                            batch.filter { it.topic == t }.map { it.offset })
                        reader.commit(batch)
                    }
                    checkPage()
                    rotate(topics, turn)
                    if (turn == 0 && policy == CleanupPolicy.COMPACT) {
                        reader.seekToBeginning(reader.assignment())
                        checkPage() // All values now come from latest.
                    }
                }
            }
        }
    }

    // At most six passes per topic to open, move, close, fold, truncate
    // and go idle. Only advance the age checks.
    private fun rotate(topics: List<Topic>, turn: Int) {
        db.execute("""
            UPDATE jpgmq.topics SET next_run='-infinity',opened_at=now()-interval '30 days'
            WHERE id IN (${topics.joinToString { it.id.toString() }});
            DO $$ DECLARE result text[]; BEGIN
                FOR i IN 1..${topics.size * 6} LOOP
                    UPDATE jpgmq.segments SET closed_at=now()-interval '10 days' WHERE closed_at IS NOT NULL;
                    CALL jpgmq.maintain(0, 7500, false, result);
                END LOOP;
            END $$;
        """)
        assertEquals(topics.size.toString(), scalar("SELECT count(*) FROM jpgmq.topics WHERE first_segment=$turn+1"))
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `cached boundaries and writes visit only the requested partition after growth`(cleanup: CleanupPolicy) {
        val t = create(TopicConfig("growth", 1) { cleanupPolicy = cleanup })
        val member = Membership(source, ConsumerConfig("alone"), listOf(t)).join()
        val p = TopicPartition(t, 0)
        val moves = listOf(Move(p, 1, 0, 1))
        db.execute("""
            ALTER TABLE jpgmq.log_${t.id}_0 SET (autovacuum_enabled=false);
            ALTER TABLE jpgmq.assignments SET (autovacuum_enabled=false);
            ALTER TABLE jpgmq.heads SET (autovacuum_enabled=false);
            ALTER TABLE jpgmq.floors SET (autovacuum_enabled=false);
            ANALYZE
        """)
        val driver = db.proxied(db.port) as PGSimpleDataSource
        driver.prepareThreshold = 1
        driver.options = "-c plan_cache_mode=force_generic_plan"
        driver.connection.use { c ->
            c.autoCommit = false
            fun rows() = c.strings("""
                SELECT coalesce(sum(seq_tup_read+idx_tup_fetch),0) FROM pg_stat_xact_user_tables
                WHERE schemaname='jpgmq'
            """).single()!!.toLong()
            fun visits(action: () -> Unit): Long {
                val before = rows()
                try {
                    action()
                    return rows() - before
                } finally {
                    c.rollback()
                }
            }
            fun beginning() = visits { assertEquals(0L, Boundary.BEGINNING.read(c, setOf(p))[p]) }
            fun seek() = visits { assertTrue(Change(member, moves, seek = true, boundary = Boundary.BEGINNING).apply(c)) }
            fun commit() = visits { assertTrue(Change(member, moves).apply(c)) }
            fun preflight() = visits { assertNotNull(Change(member, moves).begin(c)) }
            beginning()
            seek()
            commit()
            preflight()
            db.execute("""
                INSERT INTO jpgmq.log_${t.id}(partition_id,slot,base_offset,last_offset,bytes,keys,vals,key_prints)
                SELECT 0,0,n,n,64,ARRAY[n::text::bytea],ARRAY['v'::bytea],ARRAY[0] FROM generate_series(0,63) n;
                UPDATE jpgmq.heads SET next_offset=64 WHERE topic_id=${t.id};
                INSERT INTO jpgmq.groups(name) SELECT 'other-'||n FROM generate_series(1,512) n;
                INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position)
                SELECT id,${t.id},0,0 FROM jpgmq.groups WHERE name<>'alone';
                INSERT INTO jpgmq.heads(topic_id,partition_id) SELECT 999,n FROM generate_series(1,512) n;
                INSERT INTO jpgmq.floors(topic_id,partition_id) SELECT 999,n FROM generate_series(1,512) n
            """)
            // One member, one head, a floor or a log row and a few assignment probes.
            fun bounded(operation: String, rows: Long, limit: Int) =
                assertTrue(rows <= limit, "$operation visited $rows rows, expected at most $limit")
            assertAll(
                { bounded("beginningOffsets", beginning(), 3) },
                { bounded("seekToBeginning", seek(), 8) },
                { bounded("commit", commit(), 5) },
                { bounded("block preflight", preflight(), 3) },
            )
        }
    }

    @Test fun `a plan made with one member stays within its own group`() {
        val member = Membership(source, ConsumerConfig("alone"), subscription).join()
        db.execute("ANALYZE jpgmq.members, jpgmq.assignments")
        val groups = listOf(ReadGroup(subscription, true), ReadGroup(emptyList(), false))
        source.connection.use { c ->
            c.createStatement().use { it.execute("SET plan_cache_mode=force_generic_plan") }
            fun read(group: ReadGroup) {
                val page = readPage(c, member, "alone", emptyMap(), group, 32, MIB)
                assertEquals(4, page!!.positions.size)
            }
            groups.forEach(::read)
            db.execute("""
                INSERT INTO jpgmq.groups(name) SELECT 'other-'||n FROM generate_series(1,512) n;
                INSERT INTO jpgmq.members(group_id,member_id,topics,lease_until)
                SELECT id,gen_random_uuid(),ARRAY[${topic.id}],now()+interval '1 hour'
                FROM jpgmq.groups WHERE name<>'alone';
                INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position)
                SELECT id,${topic.id},0,0 FROM jpgmq.groups WHERE name<>'alone'
            """)
            c.autoCommit = false
            fun visits() = c.strings("""
                SELECT coalesce(sum(seq_tup_read+idx_tup_fetch),0) FROM pg_stat_xact_user_tables
                WHERE schemaname='jpgmq' AND relname IN ('members','assignments')
            """).single()!!.toLong()
            for (group in groups) {
                val before = visits()
                read(group)
                val delta = visits() - before
                // One membership, one lease check and the four assignments.
                assertEquals(6L, delta, "member and assignment visits")
                c.rollback()
            }
        }
    }
}
