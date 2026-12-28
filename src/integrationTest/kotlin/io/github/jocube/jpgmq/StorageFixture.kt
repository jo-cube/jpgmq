package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Timeout
import java.sql.Connection
import java.time.Duration
import java.util.concurrent.TimeUnit
import kotlin.random.Random

internal fun faultSeed(default: Long = 29L): Long = when (val value = System.getenv("JPGMQ_FAULT_SEED")) {
    null -> default
    "random" -> Random.nextLong()
    else -> value.toLong()
}

@Timeout(35)
internal abstract class StorageFixture {
    open val policy = CleanupPolicy.DELETE
    open val multiple = false
    // A second history with the same partition numbers but no surviving
    // value. Poll still has to cross its prefix and fence it independently.
    private val companionTopic by lazy {
        val state = create(TopicConfig("companion", 4) { cleanupPolicy = CleanupPolicy.COMPACT })
        val key = generateSequence(0) { it + 1 }.map { "other-$it".toByteArray() }.first { murmur2(it) and 3 == 0 }
        Publisher(source).use { p ->
            p.publish(listOf(PublishRecord(state, key, byteArrayOf(42)), PublishRecord(state, key, null)))
        }
        db.execute("""
            UPDATE jpgmq.floors SET compacted_to=2,forgotten_to=2 WHERE topic_id=${state.id} AND partition_id=0;
            UPDATE jpgmq.topics SET next_run='infinity' WHERE id=${state.id}
        """)
        state
    }
    val subscription get() = if (multiple) listOf(topic, companionTopic).sortedBy { it.id } else listOf(topic)
    val db = TestDatabase()
    val source = db.dataSource()
    lateinit var topic: Topic

    @BeforeEach open fun initialize() {
        Jpgmq.initialize(source)
        topic = create(TopicConfig("events", 4) { cleanupPolicy = policy })
    }

    @AfterEach fun cleanup() = db.close()

    // Some virtual machines set their clock back by a fraction of a second, again and again. What was stored just
    // before is then from the future, and cleanup rightly waits for it. So compacted topics store both of their times
    // five seconds early, and a pass by hand finds its work at once. A short retention needs the true age.
    fun create(config: TopicConfig): Topic = source.connection.use { c ->
        Jpgmq.createTopic(c, config).also { t ->
            if (t.compacted && config.retention > Duration.ofSeconds(5)) c.createStatement().use {
                it.execute("""
                    DO $$ BEGIN EXECUTE (
                        SELECT 'ALTER TABLE jpgmq.log_${t.id} ALTER appended_at SET DEFAULT '
                            ||pg_get_expr(adbin,adrelid)||'-interval ''5 seconds'''
                        FROM pg_attrdef WHERE adrelid='jpgmq.log_${t.id}'::regclass
                    ); END $$;
                    CREATE OR REPLACE FUNCTION early() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN NEW.compacted_at := NEW.compacted_at-interval '5 seconds'; RETURN NEW; END $$;
                    CREATE OR REPLACE TRIGGER early BEFORE INSERT ON jpgmq.latest_${t.id}
                        FOR EACH ROW EXECUTE FUNCTION early()
                """)
            }
        }
    }

    fun scalar(sql: String): String = db.query(sql).single()

    fun waitForBlocker(connection: Connection) {
        val pid = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { r -> r.next(); r.getInt(1) } }
        eventually {
            scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $pid=ANY(pg_blocking_pids(pid))") != "0"
        }
    }
}

internal fun eventually(test: () -> Boolean) {
    val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(6)
    while (!test()) {
        check(System.nanoTime() < end) { "Gate not reached" }
        Thread.yield()
    }
}
