package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Instant

/**
 * Whoever may create objects in a schema on the search path can add an operator there. If it matches the operand types
 * exactly, it wins over a built-in that needs a cast and runs with the caller's rights. So our SQL has to match exactly.
 * [CatalogTest] checks the names of functions, this one covers operators in everything that reaches the server.
 */
internal class OperatorTest : StorageFixture() {
    @BeforeEach override fun initialize() {
        db.execute(STAND_INS)
        assertTrue(scalar("SELECT count(*) FROM pg_catalog.pg_operator WHERE oprcode::text COLLATE \"C\" ~ '^stand_in'").toInt() > 500)
        val error = assertThrows(java.sql.SQLException::class.java) { scalar("SELECT 1::bigint % 1") }
        assertTrue("stand-in" in error.message!!, "the stand-ins have to be noticed")
        super.initialize()
    }

    @Test fun `no operator of another role takes the place of a built-in`() {
        Jpgmq.initialize(source)
        val topics = CleanupPolicy.entries.map { policy ->
            Jpgmq.createTopic(source, TopicConfig("$policy", 2) {
                cleanupPolicy = policy
                segments = 4
                retention = Duration.ofMillis(400)
                maxCompactionLag = Duration.ofMillis(50)
                deleteRetention = Duration.ofMillis(60)
            })
        }
        fun records(t: Topic) = List(20) { PublishRecord(t, "k$it".toByteArray(), if (it % 4 == 0) null else byteArrayOf(1)) }
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { p ->
            for (t in topics) {
                p.publish(records(t).first())
                p.send(records(t).last()).get()
                source.transaction { c -> p.publish(c, records(t)) }
            }
            p.publish(PublishRecord(topic, null, null, partition = 3))
            p.publish(List(3) { PublishRecord(topic, null, byteArrayOf(1)) })

            fun reader() = Consumer(source, ConsumerConfig("group") {
                automaticCleanup = false
                autoOffsetReset = AutoOffsetReset.EARLIEST
            }).also { it.subscribe(topics + topic) }
            reader().use { a ->
                a.commit(a.poll(Duration.ZERO)) { c -> c.createStatement().use { it.execute("SELECT 1") } }
                val all = a.assignment()
                assertEquals(10, all.size)
                a.beginningOffsets(all)
                a.offsetsForTimes(all.associateWith { Instant.EPOCH })
                a.seekToEnd(all)
                assertEquals(a.endOffsets(all), all.associateWith(a::position))
                a.seek(all.first(), 0)
                a.seekToBeginning(all)
                a.isCaughtUp()
                reader().use { b ->
                    eventually {
                        for (c in listOf(a, b)) c.commit(c.poll(Duration.ofMillis(5)))
                        a.assignment().size == 5 && b.assignment().size == 5
                    }
                }
                a.poll(Duration.ZERO)
            }

            val done = mutableSetOf<String>()
            val work = setOf("turn", "move", "fold", "expire_markers", "expire_age", "empty")
            var after = 0L
            eventually {
                val pass = cleanupPass(source, after, DEFAULT_REQUEST_TIMEOUT, 250)
                assertNull(pass.failure)
                pass.done?.let { done += it.substringBefore(' ') }
                after = pass.id ?: 0L.also { topics.forEach { t -> p.publish(records(t)) } }
                Thread.sleep(5)
                done.containsAll(work)
            }
            cleanupReport(source, DEFAULT_REQUEST_TIMEOUT)
        }

        val lookups = listOf("latest_messages('%s',9)", "messages_since('%s','-infinity',9)", "message_at('%s',0,0)",
            "messages_for_key('%s','k1')", "latest_value('%s','k1')", "offsets_for_times('%s','-infinity')")
        for (t in topics + topic) for (call in lookups) db.query("SELECT * FROM jpgmq.${call.format(t.config.name)}")
        for (view in db.query("SELECT quote_ident(viewname) FROM pg_views WHERE schemaname='jpgmq'")) db.query("SELECT * FROM jpgmq.$view")
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.topics WHERE last_error IS NOT NULL"))
        db.execute("UPDATE jpgmq.topics SET cleanup_policy='COMPACT_DELETE' WHERE cleanup_policy='COMPACT'")
        db.execute("SELECT jpgmq.delete_group('group', 'events')")
        db.execute("SELECT jpgmq.delete_group('group')")
        for (t in topics + topic) db.execute("SELECT jpgmq.delete_topic('${t.config.name}')")
    }
}

// One operator for each pair of types that a built-in accepts only after a cast.
private const val STAND_INS = """
DO $$ DECLARE a regtype; b regtype; o text; result regtype; n integer := 0;
    types regtype[] := '{smallint,integer,bigint,numeric,double precision,text,varchar,name,"\"char\"",bytea,boolean,
        uuid,oid,regclass,regrole,regproc,xid8,timestamptz,timestamp,interval,json,
        smallint[],integer[],bigint[],text[],bytea[],uuid[],timestamptz[]}';
BEGIN
    FOREACH a IN ARRAY types LOOP FOREACH b IN ARRAY types LOOP
        FOREACH o IN ARRAY '{=,<>,<,>,<=,>=,+,-,*,/,%,||,~~,!~~,~,!~,@>,&&}'::text[] LOOP
            CONTINUE WHEN EXISTS (SELECT FROM pg_operator WHERE oprname=o AND oprleft=a AND oprright=b
                AND oprnamespace='pg_catalog'::regnamespace);
            BEGIN
                EXECUTE format('SELECT pg_typeof(NULL::%s OPERATOR(pg_catalog.%s) NULL::%s)', a, o, b) INTO result;
            EXCEPTION WHEN OTHERS THEN CONTINUE; -- No such built-in, with or without a cast.
            END;
            n := n+1;
            EXECUTE format('CREATE FUNCTION public.stand_in_%s(%s,%s) RETURNS %s LANGUAGE plpgsql AS %L', n, a, b, result,
                format('BEGIN RAISE EXCEPTION %L; END', format('Reached a stand-in for %s %s %s', a, replace(o,'%','%%'), b)));
            EXECUTE format('CREATE OPERATOR public.%s (LEFTARG=%s, RIGHTARG=%s, FUNCTION=public.stand_in_%s)', o, a, b, n);
        END LOOP;
    END LOOP; END LOOP;
END $$
"""
