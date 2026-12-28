package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import javax.sql.DataSource

internal class PublishingTest : StorageFixture() {
    private fun item(p: Int = 0, bytes: Int = 1) = PublishRecord(topic, null, ByteArray(bytes), partition = p)
    private fun rows() = scalar("SELECT count(*) FROM jpgmq.log_${topic.id}")
    private fun head() = scalar("SELECT sum(next_offset) FROM jpgmq.heads")
    private fun rejected(action: () -> Unit) {
        val error = assertThrows(PublicationException::class.java, action)
        assertEquals(WriteOutcome.NOT_COMMITTED, error.outcome, error.message)
    }

    @Test fun `queued list publishers finish while a join is still uncommitted`() {
        val records = List(4) { item(it) }
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { publisher ->
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                val joining = source.beforeCommit {
                    val queued = source.transaction { writer ->
                        publisher.publish(writer, records.take(1))
                        // Both snapshots predate the commit. The first list waits on
                        // the writer and the second queues on the old tuple behind it.
                        List(2) { index ->
                            val job = tasks.submit { source.transaction { publisher.publish(it, records) } }
                            eventually {
                                scalar("""
                                    SELECT count(*) FROM pg_stat_activity
                                    WHERE datname=current_database() AND wait_event_type='Lock'
                                        AND query LIKE 'WITH want%'
                                """).toInt() == index + 1
                            }
                            job
                        }
                    }
                    queued.forEach { it.get(5, SECONDS) }
                }
                Membership(joining, ConsumerConfig("joining"), subscription).join()
            }
        }
        assertEquals("9", head())
    }

    @Test fun `splits by count and bytes and preserves input order`() {
        Publisher(source).use { p ->
            val input = List(1002) { item(1 - it % 2) }
            val results = p.publish(input)
            results.forEachIndexed { index, r -> assertEquals(PublishedRecord(topic, 1 - index % 2, index / 2L), r) }
            assertEquals("4", rows())
            p.publish(listOf(item(2, MIB), item(2, MIB / 2), item(2, MIB / 2), item(2, 1)))
            assertEquals(listOf("1", "2", "1"), db.query(
                "SELECT cardinality(vals) FROM jpgmq.log_${topic.id} WHERE partition_id=2 ORDER BY last_offset",
            ))
            assertEquals("1006", head())
        }
    }

    @Test fun `routing chooses one sticky partition per batch with explicit overrides`() {
        val legacy = create(TopicConfig("legacy", 7) { partitioner = Partitioner.MURMUR3 })
        Publisher(source).use { p ->
            assertEquals(0, p.publish(PublishRecord(topic, "21".toByteArray(), null)).partition)
            assertEquals((0xf6a5c420L % 7).toInt(), p.publish(PublishRecord(legacy, "foo".toByteArray(), null)).partition)
            assertEquals(3, p.publish(PublishRecord(topic, "21".toByteArray(), null, partition = 3)).partition)
            val nulls = List(20) { PublishRecord(topic, null) }
            repeat(5) { batch -> assertEquals(setOf(batch % 4), p.publish(nulls).map { it.partition }.toSet()) }
        }
    }

    @Test fun `validation before checkout`() {
        var touched = false
        Publisher(object : DataSource by source {
            override fun getConnection(): Connection { touched = true; error("checkout") }
        }).use { p ->
            assertTrue(p.publish(emptyList()).isEmpty())
            rejected { p.publish(item(4)) }
            rejected { p.publish(item(0, MIB + 1)) }
            rejected { p.publish(PublishRecord(topic, byteArrayOf(1), ByteArray(MIB))) }
            rejected { p.publish(PublishRecord(topic, null, null, headers = listOf(Header("\uD800", byteArrayOf())))) }
            rejected { p.publish(listOf(item(), PublishRecord(create(TopicConfig("two", 1)), null))) }
            assertFalse(touched)
        }
    }

    @ParameterizedTest @ValueSource(strings = ["missing", "all", "suppress", "raise"])
    fun `shortfall rolls back every head and insert`(fault: String) {
        val log = "jpgmq.log_${topic.id}"
        when (fault) {
            "missing" -> db.execute("DELETE FROM jpgmq.heads WHERE partition_id=1")
            "all" -> db.execute("DELETE FROM jpgmq.heads WHERE partition_id IN (0,1)")
            else -> {
                val failure = if (fault == "raise") "RAISE EXCEPTION 'second row';" else "RETURN NULL;"
                db.execute("""
                    CREATE FUNCTION fault() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN IF NEW.base_offset > 0 THEN $failure END IF; RETURN NEW; END $$;
                    CREATE TRIGGER fault BEFORE INSERT ON $log FOR EACH ROW EXECUTE FUNCTION fault()
                """)
            }
        }
        Publisher(source).use { p -> rejected { p.publish(List(501) { item() } + item(1)) } }
        assertEquals("0", rows())
        assertEquals("0", head())
    }

    @Test fun `exhaustion cannot wrap or move another partition`() {
        db.execute("UPDATE jpgmq.heads SET next_offset=${Long.MAX_VALUE} WHERE partition_id=1")
        Publisher(source).use { p -> rejected { p.publish(listOf(item(), item(1))) } }
        assertEquals("0", rows())
        assertEquals(Long.MAX_VALUE.toString(), head())
    }

    @Test fun `the last caller transaction wakes a waiting close`() {
        val gate = Gate(source)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { publisher ->
            gate.connection.use { c ->
                c.autoCommit = false
                val call = FutureTask { publisher.publish(c, listOf(item())).single() }
                val close = FutureTask { publisher.close() }
                Thread.startVirtualThread(call)
                try {
                    gate.entered.pass()
                    val closer = Thread.startVirtualThread(close)
                    eventually { closer.state == Thread.State.TIMED_WAITING }
                    assertFalse(close.isDone)
                } finally { gate.proceed.countDown() }
                assertEquals(0L, call.get(5, SECONDS).offset)
                close.get(5, SECONDS)
                c.rollback()
                assertEquals("0", rows())
            }
        }
    }

    @Test fun `transactions preserve application data and savepoints`() {
        db.execute("CREATE TABLE app(v int)")
        Publisher(source).use { p ->
            source.connection.use { c ->
                c.autoCommit = false
                fun both(i: Int): Long {
                    c.createStatement().use { it.execute("INSERT INTO app VALUES ($i)") }
                    return p.publish(c, listOf(item())).single().offset
                }
                assertEquals(0L, both(1))
                c.rollback()
                assertEquals("0", rows())
                assertEquals(0L, both(2))
                val savepoint = c.setSavepoint()
                assertEquals(1L, both(3))
                c.rollback(savepoint)
                assertEquals(1L, both(4))
                assertEquals("0", rows())
                c.commit()
                assertEquals("2", rows())
                assertEquals(listOf("2", "4"), db.query("SELECT v FROM app ORDER BY v"))
            }
        }
    }

    @Test fun `isolation refused by statement and auto commit refused locally`() {
        Publisher(source).use { p ->
            source.connection.use { c ->
                rejected { p.publish(c, listOf(item())) }
                c.autoCommit = false
                for (isolation in listOf(Connection.TRANSACTION_REPEATABLE_READ, Connection.TRANSACTION_SERIALIZABLE)) {
                    c.transactionIsolation = isolation
                    rejected { p.publish(c, listOf(item())) }
                    c.rollback()
                }
            }
        }
        assertEquals("0", head())
    }

    @ParameterizedTest @ValueSource(booleans = [true, false])
    fun `waiting publisher cannot overtake earlier commit or rollback`(commit: Boolean) {
        Publisher(source).use { p ->
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                source.connection.use { c ->
                    c.autoCommit = false
                    p.publish(c, listOf(item()))
                    val later = tasks.submit<PublishedRecord> { p.publish(item()) }
                    try {
                        waitForBlocker(c)
                        assertEquals(0L, p.publish(item(1)).offset)
                        assertEquals("1", rows())
                        assertEquals("0", scalar("SELECT next_offset FROM jpgmq.heads WHERE partition_id=0"))
                    } finally { if (commit) c.commit() else c.rollback() }
                    assertEquals(if (commit) 1L else 0L, later.get(8, SECONDS).offset)
                }
            }
        }
    }

    @Test fun `crossing publishers take lower head first and make consecutive ranges`() {
        Publisher(source).use { p ->
            Executors.newVirtualThreadPerTaskExecutor().use { tasks ->
                // Hold the lower head. A descending input must wait here *before* touching the higher one.
                source.connection.use { gate ->
                    gate.autoCommit = false
                    gate.createStatement().use { it.execute("SELECT * FROM jpgmq.heads WHERE partition_id=0 FOR UPDATE") }
                    val descending = tasks.submit<List<PublishedRecord>> { p.publish(listOf(item(1), item())) }
                    try {
                        waitForBlocker(gate)
                        gate.createStatement().use { statement ->
                            statement.executeQuery("SELECT FROM jpgmq.heads WHERE partition_id=1 FOR UPDATE SKIP LOCKED").use {
                                assertTrue(it.next(), "The publisher locked head 1 before head 0")
                            }
                        }
                    } finally { gate.rollback() }
                    descending.get(5, SECONDS)
                }
                val start = CyclicBarrier(2)
                val both = List(2) { i ->
                    tasks.submit<List<PublishedRecord>> {
                        start.await(5, SECONDS)
                        p.publish(List(1002) { item((it + i) % 2) })
                    }
                }.flatMap { it.get(8, SECONDS) }
                repeat(2) { part ->
                    assertEquals((1L..1002L).toList(), both.filter { it.partition == part }.map { it.offset }.sorted())
                }
            }
        }
    }

    @Test fun `only distinct partitions need ordered locking even with many chunks`() {
        val locks = mutableListOf<Boolean>()
        val probe = object : DataSource by source {
            override fun getConnection(): Connection {
                val c = source.connection
                return object : Connection by c {
                    override fun prepareStatement(sql: String): java.sql.PreparedStatement {
                        locks.add("FOR NO KEY UPDATE" in sql)
                        return c.prepareStatement(sql)
                    }
                }
            }
        }
        Publisher(probe).use { p ->
            p.publish(item())
            p.publish(List(501) { item() })
            p.publish(listOf(item(1), item()))
            db.execute("DELETE FROM jpgmq.heads WHERE partition_id=2")
            rejected { p.publish(List(501) { item(2) }) }
        }
        assertEquals("0", scalar("SELECT count(*) FROM jpgmq.log_${topic.id} WHERE partition_id=2"))
        assertEquals(listOf(false, false, true, false), locks)
    }
}
