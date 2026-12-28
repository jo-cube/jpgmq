package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.SQLException
import java.util.concurrent.ExecutionException
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class SharedCleanupTest : CompactFixture() {
    private fun automatic(pool: DataSource = source) = cleanupPass(pool, 0, DEFAULT_REQUEST_TIMEOUT, 250, true)

    @Test fun `one database gate survives a killed pass and only automatic workers share its rest`() {
        val first = topic
        publish()
        due()
        topic = create(TopicConfig("second", 1))
        publish()
        due()
        db.execute("""
            CREATE FUNCTION gated() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN PERFORM pg_advisory_xact_lock(77); RETURN NEW; END $$;
            CREATE TRIGGER gated BEFORE INSERT ON jpgmq.segments FOR EACH ROW
                WHEN (NEW.topic_id=${first.id}) EXECUTE FUNCTION gated()
        """)
        source.connection.use { gate ->
            gate.autoCommit = false
            gate.createStatement().use { it.execute("SELECT pg_advisory_xact_lock(77)") }
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                val victim = tasks.submit<CleanupPass> { automatic() }
                try {
                    waitForBlocker(gate)
                    val pid = scalar("SELECT pid FROM pg_locks WHERE locktype='advisory' AND objid=77 " +
                        "AND database=(SELECT oid FROM pg_database WHERE datname=current_database()) AND NOT granted")
                    val others = List(16) { tasks.submit<Long?> { automatic().id } }
                    others.forEach { assertNull(it.get(5, SECONDS)) }
                    assertEquals(topic.id, maintain(source))
                    assertEquals("t", scalar("SELECT pg_terminate_backend($pid,5000)"))
                    assertTrue(assertThrows(ExecutionException::class.java) { victim.get(5, SECONDS) }.cause is SQLException)
                } finally {
                    gate.rollback()
                }
            }
        }
        assertEquals("0", scalar("SELECT write_segment FROM jpgmq.topics WHERE id=${first.id}"))
        val next = automatic()
        assertEquals(first.id, next.id)
        assertTrue(next.restMillis >= 1)
        assertEquals("t", scalar("SELECT rest_until>looked_at FROM jpgmq.cleanup_clock"))
        db.execute("UPDATE jpgmq.cleanup_clock SET rest_until=now()+interval '15 seconds'")
        repeat(5) { assertNull(automatic().id) }
        assertNotNull(maintain(source))
        assertNull(automatic().id)
        db.execute("UPDATE jpgmq.cleanup_clock SET rest_until=now()+interval '1 hour'")
        assertNotNull(automatic().id)
    }

    @Test fun `quiet segments start their alert clock with the first append even without a worker`() {
        for (policy in CleanupPolicy.entries) {
            topic = create(TopicConfig("quiet_${policy.name}", 1) { cleanupPolicy = policy })
            db.execute("UPDATE jpgmq.topics SET opened_at=now()-interval '20 days' WHERE id=${topic.id}")
            val view = "FROM jpgmq.cleanup WHERE topic='${topic.config.name}'"
            fun idle() = assertEquals("idle/clear", scalar(
                "SELECT status||'/'||coalesce(overdue_since::text,'clear') $view",
            ))
            idle()
            publish()
            idle()
            db.execute("UPDATE jpgmq.heads SET first_append=now()-interval '20 days' WHERE topic_id=${topic.id}")
            publish()
            db.execute("UPDATE jpgmq.cleanup_clock SET looked_at=now()-interval '6 minutes'")
            assertEquals("no recent worker", scalar("SELECT status $view"))
            source.connection.use { lock ->
                lock.autoCommit = false
                lock.createStatement().use { it.execute("SELECT FROM jpgmq.topics FOR UPDATE") }
                assertNull(automatic().id)
                assertEquals("no progress", scalar("SELECT status $view"))
                val version = scalar("SELECT xmin FROM jpgmq.cleanup_clock")
                repeat(3) { assertNull(automatic().id) }
                assertEquals(version, scalar("SELECT xmin FROM jpgmq.cleanup_clock"))
                lock.rollback()
            }
        }
    }

    @Test fun `only explicitly authorized callers can invoke owner cleanup`() {
        assertEquals(listOf("cleanup_report", "maintain"), db.query("""
            SELECT proname FROM pg_proc p WHERE pronamespace='jpgmq'::regnamespace AND prokind='p'
              AND prosecdef AND 'search_path=pg_catalog, pg_temp'=ANY(proconfig) AND 'jit=off'=ANY(proconfig)
              AND proargmodes[array_length(proargmodes,1)]='o' AND proallargtypes[array_length(proallargtypes,1)]='text[]'::regtype
              AND NOT EXISTS (SELECT FROM aclexplode(coalesce(proacl,acldefault('f',proowner))) WHERE grantee=0)
            ORDER BY proname
        """))
    }

    @ParameterizedTest
    @ValueSource(strings = ["App-Owner", "svc.team", "svc@project.iam"])
    fun `quoted owners create and clean topics`(name: String) {
        val owner = "\"$name\""
        db.executeAsAdmin("CREATE ROLE $owner; GRANT $owner TO ${db.name}; REASSIGN OWNED BY ${db.name} TO $owner")
        try {
            topic = source.connection.use { c ->
                c.createStatement().use { it.execute("SET ROLE $owner") }
                Jpgmq.createTopic(c, TopicConfig("owned", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
            }
            put(item("key"))
            db.execute("UPDATE $log SET appended_at=now()-interval '1 minute'")
            rotate()
            steps(2)
            assertEquals("1/0/0/1", floor())
            assertEquals("0", scalar("SELECT count(*) FROM $log"))
        } finally {
            db.executeAsAdmin("REASSIGN OWNED BY $owner TO ${db.name}; DROP OWNED BY $owner; DROP ROLE $owner")
        }
    }

    @Test fun `topic creation and cleanup agree on one owner`() {
        state()
        put(item("key"))
        due()
        val role = db.name + "_other"
        db.executeAsAdmin("CREATE ROLE $role; GRANT $role TO ${db.name}")
        try {
            db.execute("GRANT USAGE, CREATE ON SCHEMA jpgmq TO $role; GRANT ALL ON ALL TABLES IN SCHEMA jpgmq TO $role")
            source.connection.use { c ->
                c.createStatement().use { it.execute("SET ROLE $role") }
                val error = assertThrows(SQLException::class.java) { Jpgmq.createTopic(c, TopicConfig("different", 1)) }
                assertEquals("42501", error.sqlState)
                assertTrue("owner" in error.message!!)
            }
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.topics WHERE name='different'"))
            for (table in listOf(latest, "${log}_2", log)) {
                db.execute("ALTER TABLE $table OWNER TO $role")
                assertNull(maintain(source), table)
                db.execute("ALTER TABLE $table OWNER TO ${db.name}")
            }
            assertEquals(topic.id, maintain(source))
        } finally {
            db.executeAsAdmin("REASSIGN OWNED BY $role TO ${db.name}; DROP OWNED BY $role; DROP ROLE $role")
        }
    }

    @Test fun `a server refusal rolls back locally and the next topic still runs`() {
        publish()
        due()
        val first = topic.id
        topic = create(TopicConfig("other", 1))
        publish()
        due()
        db.execute("""
            CREATE FUNCTION refused() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE insufficient_privilege; END $$;
            CREATE TRIGGER refused BEFORE INSERT ON jpgmq.segments FOR EACH ROW
                WHEN (NEW.topic_id=$first) EXECUTE FUNCTION refused()
        """)
        val schedule = CleanupSchedule()
        val config = MaintenanceConfig()
        repeat(4) { assertEquals(0L, schedule.run(source, config)) }
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NOT NULL AND topic_id=${topic.id}"))
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.topics WHERE id=$first AND last_attempt IS NOT NULL " +
            "AND last_error LIKE '42501 %' AND isfinite(next_run)"))
    }

    @Test fun `only the latest winner follows the rest after repeated clock corrections`() {
        publish()
        due()
        val workers = List(20) { CleanupSchedule() }
        workers[0].run(source, null)
        db.execute("UPDATE jpgmq.cleanup_clock SET rest_until='-infinity'")
        workers[1].run(source, null)
        assertEquals("2", scalar("SELECT pass_number FROM jpgmq.cleanup_clock"))
        repeat(2) {
            db.execute("UPDATE jpgmq.cleanup_clock SET rest_until=now()+interval '2 seconds'")
            workers.forEachIndexed { index, worker ->
                val delay = worker.run(source, null)
                if (index == 1) assertTrue(delay in 1..SECONDS.toNanos(2))
                else assertTrue(delay >= SECONDS.toNanos(4))
            }
        }
        assertEquals("2", scalar("SELECT pass_number FROM jpgmq.cleanup_clock"))
        db.execute("UPDATE jpgmq.cleanup_clock SET rest_until=now()+interval '1 hour'")
        workers[1].run(source, null)
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.segments WHERE closed_at IS NOT NULL"))
    }

    @Test fun `a clock jump during a pass can neither erase nor multiply the bounded rest`() {
        assertEquals("20000", scalar("SELECT jpgmq.rest_delay(now(),now()+interval '1 hour')"))
        assertEquals("1", scalar("SELECT jpgmq.rest_delay(now(),now()-interval '1 hour')"))
    }

    @Test fun `the earliest retry can belong to another topic and never extends shared rest`() {
        publish()
        due()
        val plan = CleanupSchedule()
        plan.run(source, null)
        assertEquals("1", scalar("SELECT write_segment FROM $catalog"))
        val other = create(TopicConfig("other", 1))
        db.execute("""
            UPDATE jpgmq.cleanup_clock SET rest_until='-infinity',looked_at='-infinity';
            UPDATE jpgmq.topics SET next_run=clock_timestamp()+
                CASE WHEN id=${other.id} THEN interval '2 seconds' ELSE interval '1 minute' END
        """)
        assertTrue(plan.run(source, null) in 1..SECONDS.toNanos(2))
        assertEquals("-infinity", scalar("SELECT rest_until FROM jpgmq.cleanup_clock"))
        assertEquals("0", scalar("SELECT max(segment) FROM jpgmq.heads"))
        wake()
        plan.run(source, null)
        assertEquals("1", scalar("SELECT min(segment) FROM jpgmq.heads WHERE topic_id=${topic.id}"))
    }

    @Test fun `a steady stream stays bounded next to a calm topic over an hour of virtual time`() {
        // Use the server's actual control law. At 160 offsets/ms a full
        // pass takes 250 ms plus 2 ms overhead. Each sweep splits a
        // snapshot evenly over partitions. Arrivals wait for the next
        // sweep but count in every sample. Alternate eligible topics.
        db.execute("""
            DO $$
            DECLARE
                elapsed float8;
                cost float8;
                pending float8[];
                rate float8[];
                previous numeric[];
                factor numeric[];
                i integer;
                folded integer;
                parts CONSTANT integer := 64;
                load integer;
                remaining integer[];
                slice integer[];
            BEGIN
                FOREACH load IN ARRAY ARRAY[3,25,45] LOOP
                    remaining := ARRAY[0,0];
                    slice := ARRAY[0,0];
                    elapsed := 0;
                    pending := ARRAY[400000,400000];
                    rate := ARRAY[1.6*load,0.1];
                    factor := ARRAY[10,10];
                    previous := ARRAY[NULL::numeric,NULL];
                    i := 1;
                    WHILE elapsed < 3600000 LOOP
                        IF remaining[i]=0 AND pending[i] < 5000 THEN i := 3-i; END IF;
                        IF remaining[i]=0 AND pending[i] < 5000 THEN
                            cost := 5000;
                        ELSE
                            IF remaining[i]=0 THEN
                                remaining[i] := parts;
                                slice[i] := least(40000,trunc(pending[i]/parts));
                            END IF;
                            folded := slice[i];
                            remaining[i] := remaining[i]-1;
                            cost := folded/160.0 + 2;
                            pending[i] := pending[i]-folded;
                            factor[i] := jpgmq.next_rest(factor[i],previous[i],
                                (pending[i]+cost*rate[i])::numeric,40000);
                            IF elapsed > 1800000 AND load<=3 AND factor[i]<>10 THEN
                                RAISE EXCEPTION 'At % percent, % parts, rest %',load,parts,factor[i];
                            END IF;
                            previous[i] := pending[i]+cost*rate[i];
                            cost := cost*(1+least(factor[1],factor[2]));
                            i := 3-i;
                        END IF;
                        elapsed := elapsed + cost;
                        FOR j IN 1..2 LOOP
                            pending[j] := pending[j]+rate[j]*cost;
                            IF elapsed > 1800000 AND pending[j] > 1000000 THEN
                                RAISE EXCEPTION 'At % percent, % parts, topic % behind by %',load,parts,j,pending[j];
                            END IF;
                        END LOOP;
                    END LOOP;
                END LOOP;
            END $$
        """)
    }

    @Test fun `growth can cut rest to a quarter and smaller samples hold it until one full budget fits`() {
        assertEquals(0.25, scalar("SELECT jpgmq.next_rest(0.5,90,100,20)").toDouble())
        assertEquals("0.25", scalar("SELECT jpgmq.next_rest(0.25,100,90,20)"))
        assertEquals("10", scalar("SELECT jpgmq.next_rest(0.25,90,20,20)"))
        state()
        repeat(7) { put(item("k")) }
        rotate()
        db.execute("UPDATE jpgmq.topics SET pass_limit=2,seen_waiting=1,rest_factor=1 WHERE id=${topic.id}")
        assertEquals(5.0, automatic().waiting)
        assertEquals(0.5, scalar("SELECT rest_factor FROM $catalog").toDouble())
        db.execute("UPDATE jpgmq.cleanup_clock SET rest_until='-infinity'")
        assertEquals(1.0, automatic().waiting)
        assertEquals(10.0, scalar("SELECT rest_factor FROM $catalog").toDouble())
    }

    @Test fun `a short partition tail does not set the budget for the whole topic`() {
        topic = create(TopicConfig("wide", 64) { cleanupPolicy = CleanupPolicy.COMPACT })
        put(*List(64) { item("k$it") }.toTypedArray())
        rotate()
        db.execute("UPDATE jpgmq.topics SET seen_waiting=1,rest_factor=0.25 WHERE id=${topic.id}")
        assertTrue(automatic().waiting!! > 32)
        assertEquals(10.0, scalar("SELECT rest_factor FROM $catalog").toDouble())
    }

    @Test fun `only active folds may shorten the database rest`() {
        fun delay(end: String = "now()") =
            scalar("SELECT jpgmq.rest_delay(($end)-interval '100 milliseconds',$end)").toDouble()
        val recent = "rest_factor=0.25,last_fold=now()-interval '5 seconds',idle_leaf=NULL"
        db.execute("UPDATE jpgmq.topics SET $recent WHERE id=${topic.id}")
        assertEquals(1000.0, delay(), "DELETE")
        state()
        db.execute("UPDATE jpgmq.topics SET $recent WHERE id=${topic.id}")
        assertEquals(25.0, delay())
        // No further samples, as with an orphaned grant or a locked topic.
        assertEquals(1000.0, delay("now()+interval '21 seconds'"))
        for (change in listOf("attempts=1", "last_error='failure'", "idle_leaf='${log}_0'::regclass")) {
            db.execute("UPDATE jpgmq.topics SET $change WHERE id=${topic.id}")
            assertEquals(1000.0, delay(), change)
            db.execute("UPDATE jpgmq.topics SET attempts=0,last_error=NULL,idle_leaf=NULL WHERE id=${topic.id}")
        }
    }

    @Test fun `an idle scan skips all four hundred grant probes and a due scan stops at its winner`() {
        // The selector needs only catalog rows. Fail the probe itself if
        // it touches any of the sleeping topics, even once.
        db.execute("""
            INSERT INTO jpgmq.topics(name,partitions,retention_millis,cleanup_policy,min_compaction_lag_millis,
                max_compaction_lag_millis,min_cleanable_dirty_ratio,delete_retention_millis,partitioner,
                compression,key_lookup,slots,max_message_bytes,next_run)
            SELECT 'quiet'||i,1,1,'COMPACT',0,1,0.5,1,'MURMUR2','OFF',true,4,1,'infinity'
            FROM generate_series(1,399) i;
            CREATE SEQUENCE probes;
            CREATE OR REPLACE FUNCTION jpgmq.can_clean(t jpgmq.topics) RETURNS boolean LANGUAGE plpgsql AS $$
            BEGIN
                IF t.id<>${topic.id} THEN RAISE EXCEPTION 'Checked sleeping topic %',t.id; END IF;
                PERFORM nextval('public.probes');
                RETURN true;
            END $$
        """)
        assertNull(automatic().id)
        assertEquals("f", scalar("SELECT is_called FROM probes"))
        publish()
        due()
        assertEquals(topic.id, automatic().id)
        assertEquals("1", scalar("SELECT last_value FROM probes"))
    }
}
