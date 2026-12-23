package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.api.parallel.Isolated
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.SQLWarning
import java.time.Duration
import java.util.concurrent.ExecutionException
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

@Isolated // ALTER SYSTEM affects the whole disposable server.
internal class StandbyTest : StorageFixture() {
    private val timeout = Duration.ofMillis(300)
    private val record get() = PublishRecord(topic, null, partition = 0)

    private fun missingStandby(action: () -> Unit) {
        fun reload(expected: String) {
            db.executeAsAdmin("SELECT pg_reload_conf()")
            eventually { scalar("SHOW synchronous_standby_names") == expected }
        }
        assertEquals("", scalar("SHOW synchronous_standby_names"))
        try {
            db.executeAsAdmin("ALTER SYSTEM SET synchronous_standby_names='absent'")
            reload("absent")
            action()
        } finally {
            db.executeAsAdmin("ALTER SYSTEM RESET synchronous_standby_names")
            reload("")
        }
    }

    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a locally stored write with a cancelled standby wait is unconfirmed`(send: Boolean) {
        Publisher(source, PublisherConfig { requestTimeout = timeout }).use { p ->
            missingStandby {
                val failure = if (send) {
                    assertThrows(ExecutionException::class.java) { p.send(record).get(5, SECONDS) }.cause as PublicationException
                } else assertThrows(PublicationException::class.java) { p.publish(record) }
                assertEquals(PublicationOutcome.UNKNOWN, failure.outcome)
                assertTrue(failure.message!!.contains("standby"))
            }
        }
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
    }

    @Test fun `an opaque warning after a notice cannot prove synchronous replication`() {
        val pool = object : DataSource by source {
            override fun getConnection(): Connection {
                val c = source.connection
                return object : Connection by c {
                    override fun prepareStatement(sql: String): PreparedStatement {
                        val s = c.prepareStatement(sql)
                        return object : PreparedStatement by s {
                            override fun getWarnings() = SQLWarning("notice", "00000").apply {
                                nextWarning = SQLWarning("no driver metadata", "01000")
                            }
                        }
                    }
                }
            }
        }
        Publisher(pool).use { p ->
            val failure = assertThrows(PublicationException::class.java) { p.publish(record) }
            assertEquals(PublicationOutcome.UNKNOWN, failure.outcome)
        }
    }

    @Test fun `unrelated server warnings still allow confirmation`() {
        db.execute("""
            CREATE FUNCTION warn() RETURNS trigger LANGUAGE plpgsql AS $$
            BEGIN RAISE WARNING 'unrelated'; RETURN NEW; END $$;
            CREATE TRIGGER warn BEFORE INSERT ON jpgmq.log_${topic.id} FOR EACH ROW EXECUTE FUNCTION warn()
        """)
        Publisher(source).use { p -> assertEquals(0L, p.publish(record).offset) }
    }

    private fun cancelWait(action: () -> Unit) {
        val work = FutureTask { action() }
        Thread.startVirtualThread(work)
        eventually {
            db.query("SELECT pg_cancel_backend(pid) FROM pg_stat_activity WHERE datname=current_database() AND wait_event='SyncRep'") == listOf("t")
        }
        work.get(5, SECONDS)
    }

    @Test fun `administrator cancellation also leaves publication unconfirmed`() {
        Publisher(source).use { p ->
            missingStandby {
                cancelWait {
                    val error = assertThrows(PublicationException::class.java) { p.publish(record) }
                    assertEquals(PublicationOutcome.UNKNOWN, error.outcome)
                }
            }
        }
        assertEquals("1", scalar("SELECT count(*) FROM jpgmq.messages_events"))
    }

    @ParameterizedTest @EnumSource(value = CleanupPolicy::class, names = ["DELETE", "COMPACT"])
    fun `local positions survive cancelled standby waits including effects seek and recovery`(cleanup: CleanupPolicy) {
        if (cleanup == CleanupPolicy.COMPACT) topic = create(TopicConfig("state", 4) { cleanupPolicy = cleanup })
        db.execute("CREATE TABLE effect(n int)")
        publish(3)
        val faults = LostReplies(source)
        Consumer(faults, ConsumerConfig("standby") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            requestTimeout = timeout
            maxPollRecords = 1
        }).use { c ->
            c.subscribe(topic)
            val one = c.poll(Duration.ZERO)
            val two = c.poll(Duration.ZERO)
            val three = c.poll(Duration.ZERO)
            fun position() = scalar("SELECT position FROM jpgmq.assignments WHERE partition_id=0")
            missingStandby {
                c.commit(one)
                assertEquals("1", position())
                // JDBC commit has no Statement. Cancel its wait from another session.
                cancelWait { c.commit(two) { it.createStatement().use { s -> s.execute("INSERT INTO effect VALUES (1)") } } }
                assertEquals("2", position())
                assertEquals("1", scalar("SELECT count(*) FROM effect"))
                faults.loseWrite = true
                c.commit(three)
                assertEquals("3", position())
                assertEquals("2", scalar("SELECT generation FROM jpgmq.assignments WHERE partition_id=0"))
                c.seek(TopicPartition(topic, 0), 1)
                assertEquals("1", position())
            }
            assertEquals(1L, c.poll(Duration.ZERO).single().offset)
        }
    }
}
