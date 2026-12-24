package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.time.Duration.ZERO

internal class CompactTripTest : TripTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class TripTest : StorageFixture() {
    @Test fun `warm JDBC turns include driver traffic with auto commit disabled`() {
        val measured = db.proxied(db.port) as PGSimpleDataSource
        measured.socketFactory = Meter::class.java.name
        oneSlot(measured) { isAutoCommit = false }.use { pool ->
            pool.connection.close()
            fun turns(label: String, expected: Long, action: () -> Unit) {
                val start = Meter.trips.get()
                action()
                val trips = Meter.trips.get() - start
                println("$label $trips")
                assertEquals(expected, trips, label)
                pool.connection.use { raw ->
                    assertFalse(raw.autoCommit)
                    assertEquals(2000, raw.networkTimeout)
                }
            }
            val record = PublishRecord(topic, null, keyFor(0), partition = if (topic.compacted) null else 0)
            val config = PublisherConfig { automaticCleanup = false; requestTimeout = java.time.Duration.ofSeconds(1) }
            Publisher(pool, config).use { p ->
                p.publish(record)
                turns("single", 1) { p.publish(record) }
                turns("batch", 1) { p.publish(List(6) { record }) }
                pool.connection.use { raw ->
                    val start = Meter.trips.get()
                    p.publish(raw, listOf(record))
                    assertEquals(1L, Meter.trips.get() - start, "caller")
                    raw.rollback()
                }
                turns("send", 1) { p.send(record).get() }
            }
            val group = Membership(pool, ConsumerConfig("probe"), subscription)
            val first = group.join()
            turns("heartbeat", 1) { assertTrue(group.heartbeat(first, System.nanoTime() + 45_000_000_000L)) }
            lateinit var second: Member
            turns("takeover", 11) { second = group.join() }
            turns("leave", 8) { group.rebalance(second) }
            group.rebalance(first)
            val faults = LostReplies(pool)
            consumer(faults, limit = 1).use { c ->
                lateinit var batch: ConsumerBatch
                turns("join + read", 12) { batch = c.poll(ZERO) }
                turns("commit", 1) { c.commit(batch) }
                turns("duplicate", 0) { c.commit() }
                turns("buffer", 0) { batch = c.poll(ZERO) }
                turns("block", 3) { c.commit(batch) {} }
                turns("seek", 1) { c.seek(TopicPartition(topic, 0), 0) }
                turns("read", 1) { batch = c.poll(ZERO) }
                faults.loseWrite = true
                turns("lost reply", 2) { c.commit(batch) }
                turns("seek end", 1) { c.seekToEnd(TopicPartition(topic, 0)) }
                c.seek(TopicPartition(topic, 0), 0)
                if (topic.compacted) {
                    turns("restart", 1) { c.seekToBeginning(TopicPartition(topic, 0)) }
                    turns("clear", 3) { c.seekToBeginning(TopicPartition(topic, 0)) {} }
                } else {
                    db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
                    turns("gap", 1) { assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) } }
                }
            }
            turns("cleanup", 1) { maintain(pool) }
            db.execute("UPDATE jpgmq.cleanup_clock SET looked_at='-infinity',reported_at='-infinity'")
            turns("automatic with report", 2) { CleanupSchedule().run(pool, null) }
            turns("automatic", 1) { CleanupSchedule().run(pool, null) }
        }
    }
}
