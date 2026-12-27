package io.github.jocube.jpgmq

import io.github.jocube.jpgmq.WriteOutcome.NOT_COMMITTED
import io.github.jocube.jpgmq.WriteOutcome.UNKNOWN
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.CountDownLatch
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import javax.sql.DataSource

internal class ConsumerStateEdgeTest : StorageFixture() {
    private val short = Duration.ofSeconds(5)

    private fun config(
        group: String = "edge",
        block: ConsumerConfig.Options.() -> Unit = {},
    ) = ConsumerConfig(group) {
        autoOffsetReset = AutoOffsetReset.EARLIEST
        automaticCleanup = false
        block()
    }

    private fun publish(t: Topic, count: Int, partitions: Int = t.config.partitions) {
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            for (p in 0 until partitions) {
                for (i in 0 until count) {
                    val key = if (t.compacted) byteArrayOf(p.toByte(), i.toByte()) else null
                    writer.publish(PublishRecord(t, key, byteArrayOf(i.toByte()), partition = if (t.compacted) null else p))
                }
            }
        }
    }

    @Test fun `reset clears a compacted skip left by an abandoned fetch`() {
        // Five topics place compact in a second read group so a post-reset read of group 0 does not rescan compact.
        val others = (0 until 4).map { create(TopicConfig("skip-other-$it", 1)) }
        val compact = create(TopicConfig("skip-reset", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
        })
        topic = compact
        publish(others[0], 2)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, byteArrayOf(1), byteArrayOf(0)))
            writer.publish(PublishRecord(compact, byteArrayOf(1), null))
        }
        db.execute("UPDATE jpgmq.topics SET next_run='infinity', idle_leaf=NULL")
        rotate()
        repeat(3) { assertEquals(compact.id, maintain(source)) }
        db.execute("UPDATE jpgmq.topics SET next_run='infinity', idle_leaf=NULL")
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(others + compact)
            val p0 = TopicPartition(others[0], 0)
            val cp = TopicPartition(compact, 0)
            val b0 = c.poll(short)
            assertEquals(listOf(p0 to 0L), b0.map { it.topicPartition to it.offset })
            assertEquals(0L, c.position(cp))
            c.pause(listOf(p0))
            val gate = FetchGate(source)
            switcher.next = gate
            try {
                assertTrue(c.poll(Duration.ofNanos(1)).isEmpty())
                gate.entered.pass()
            } finally { gate.proceed.countDown() }
            // Rollback queues behind the abandoned fetch that recorded skipTo = 2 on compact, then resets.
            assertThrows(IllegalStateException::class.java) {
                c.commit(b0) { throw IllegalStateException("roll back") }
            }
            // Resume p0 so the next poll reads group 0 only and must not apply the stale skipTo on compact.
            c.resume(listOf(p0))
            val replay = c.poll(short)
            assertEquals(listOf(p0 to 0L), replay.map { it.topicPartition to it.offset })
            assertEquals(0L, c.position(cp))
        }
    }

    @Test fun `reset drops held buffers on paused partitions`() {
        val t = create(TopicConfig("reset-held", 1))
        publish(t, 4)
        Consumer(source, config { maxPollRecords = 1 }).use { c ->
            c.subscribe(t)
            val b0 = c.poll(short)
            assertEquals(listOf(0L), b0.map { it.offset })
            c.pause(c.assignment())
            assertThrows(IllegalStateException::class.java) {
                c.commit(b0) { throw IllegalStateException("roll back") }
            }
            c.resume(c.assignment())
            assertEquals(listOf(0L), c.poll(short).map { it.offset })
        }
    }

    @Test fun `seek drops held buffers on paused partitions`() {
        val t = create(TopicConfig("seek-held", 1))
        publish(t, 4)
        Consumer(source, config { maxPollRecords = 1 }).use { c ->
            c.subscribe(t)
            c.commit(c.poll(short))
            c.pause(c.assignment())
            c.seekToBeginning(c.assignment())
            c.resume(c.assignment())
            assertEquals(listOf(0L), c.poll(short).map { it.offset })
        }
    }

    @Test fun `effects rejects a skip batch whose partition was forgotten after failed release`() {
        val t0 = create(TopicConfig("eff-a", 1))
        val t1 = create(TopicConfig("eff-b", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
        })
        topic = t1
        db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(t1, byteArrayOf(9), byteArrayOf(1)))
            writer.publish(PublishRecord(t1, byteArrayOf(9), null))
        }
        rotate()
        repeat(3) { assertEquals(t1.id, maintain(source)) }
        db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(listOf(t0, t1))
            val skipBatch = c.poll(short)
            assertTrue(skipBatch.isEmpty())
            val p1 = TopicPartition(t1, 0)
            assertEquals(2L, c.position(p1))
            assertEquals(0L, c.committed(p1))
            val peer = Membership(source, config(), listOf(t0, t1))
            val other = peer.join()
            try {
                // Allow the read query to observe announcement and run giveUp(), fail release SQL.
                val count = AtomicInteger()
                switcher.sticky = object : Intercept(source) {
                    override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                        if (count.incrementAndGet() >= 2) {
                            return connection.createStatement().use { it.executeQuery("SELECT 1/0") }
                        }
                        return statement.executeQuery()
                    }
                }
                c.poll(ZERO)
                switcher.sticky = null
                assertFalse(p1 in c.assignment())
                var ran = false
                val error = assertThrows(CommitException::class.java) {
                    c.commit(skipBatch) { ran = true }
                }
                assertEquals(NOT_COMMITTED, error.outcome)
                assertFalse(ran)
            } finally {
                switcher.sticky = null
                peer.rebalance(other)
            }
        }
    }

    @Test fun `loss precedes reacquisition when a withdrawn handover expires during the heads read`() {
        val topics = List(6) { create(TopicConfig("transfer-$it", 1)) }
        val all = topics.map { TopicPartition(it, 0) }.toSet()
        val moving = all.filterIndexed { i, _ -> i % 2 == 1 }.toSet()
        topics.forEach { publish(it, 1) }
        val events = mutableListOf<Pair<String, Set<TopicPartition>>>()
        val input = Switch(source)
        val clock = HandoverClock()
        val config = config()
        Consumer(input, config).use { c ->
            c.subscribe(topics, object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    assertEquals(all, c.assignment())
                    events.add("assigned" to partitions.toSet())
                }

                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    assertTrue(c.assignment().containsAll(partitions))
                    events.add("revoked" to partitions.toSet())
                }

                override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                    assertEquals(all - moving, c.assignment())
                    for (p in partitions) {
                        assertThrows(IllegalArgumentException::class.java) { c.position(p) }
                        assertThrows(IllegalArgumentException::class.java) { c.pause(listOf(p)) }
                    }
                    events.add("lost" to partitions.toSet())
                }
            })
            clock.install(c)
            val first = c.poll(ZERO)
            val unpaid = c.poll(ZERO)
            assertEquals(2, unpaid.size)
            assertEquals(all, (first + unpaid).map { it.topicPartition }.toSet())
            assertEquals(listOf("assigned" to all), events)
            events.clear()

            val peer = Membership(source, config, topics)
            val other = peer.join()
            try {
                assertEquals("3", scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL"))
                c.commit(first)
            } finally { peer.rebalance(other) }
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL"))
            // Both groups are at their heads. Losing unpaid work rewinds the
            // retained partition too, so a second read would find work.
            input.next = clock.expireOnRead(source, config)
            val replay = c.poll(ZERO)
            assertEquals(listOf("lost" to moving, "assigned" to moving), events)
            assertEquals(unpaid.map { it.topicPartition to it.offset }, replay.map { it.topicPartition to it.offset })
            c.commit(replay)
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `withdrawn handover rewinds fetched offset and delivers remaining records`() {
        val t = create(TopicConfig("obs-fetched", 2))
        publish(t, 4)
        Consumer(source, config { maxPollRecords = 1 }).use { c ->
            c.subscribe(t)
            val b0 = c.poll(short)
            val b1 = c.poll(short)
            val p0 = b0.single().topicPartition
            val p1 = b1.single().topicPartition
            assertNotEquals(p0, p1)
            val peer = Membership(source, config(), listOf(t))
            val other = peer.join()
            // Commit only the non-announced partition so the announced partition keeps uncommitted work.
            val announced = TopicPartition(t, scalar("SELECT partition_id FROM jpgmq.assignments WHERE topic_id=${t.id} AND next_member_id IS NOT NULL").toInt())
            val keptBatch = if (announced == p1) b0 else b1
            c.commit(keptBatch)
            peer.rebalance(other)
            val seen = mutableListOf<Long>()
            while (true) {
                val batch = c.poll(ZERO)
                if (batch.isEmpty()) break
                for (r in batch) if (r.topicPartition == announced) seen.add(r.offset)
            }
            assertEquals(listOf(1L, 2L, 3L), seen)
        }
    }

    @Test fun `announcement discards held buffers on a paused partition`() {
        val t = create(TopicConfig("obs-held", 2))
        publish(t, 4)
        Consumer(source, config { maxPollRecords = 1 }).use { c ->
            c.subscribe(t)
            val b0 = c.poll(short)
            val b1 = c.poll(short)
            val p0 = b0.single().topicPartition
            val p1 = b1.single().topicPartition
            c.pause(listOf(p0, p1))
            val peer = Membership(source, config(), listOf(t))
            val other = peer.join()
            try {
                val announced = TopicPartition(t, scalar("SELECT partition_id FROM jpgmq.assignments WHERE topic_id=${t.id} AND next_member_id IS NOT NULL").toInt())
                val keptBatch = if (announced == p1) b0 else b1
                c.commit(keptBatch)
                c.resume(listOf(announced))
                // While still announced, the held buffer must be gone so nothing from announced is delivered.
                val during = c.poll(ZERO)
                assertTrue(during.none { it.topicPartition == announced })
            } finally {
                peer.rebalance(other)
            }
        }
    }

    @Test fun `withdrawn handover without listener clears deadline and keeps partition`() {
        val t = create(TopicConfig("obs-withdrawn", 2))
        publish(t, 4)
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            c.poll(short)
            c.poll(short)
            val peer = Membership(source, config(), listOf(t))
            val other = peer.join()
            val announced = TopicPartition(t, scalar("SELECT partition_id FROM jpgmq.assignments WHERE topic_id=${t.id} AND next_member_id IS NOT NULL").toInt())
            c.poll(ZERO) // observe announcement with uncommitted work
            val beforeGen = scalar("SELECT generation FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=${announced.partition}").toLong()
            peer.rebalance(other)
            c.poll(ZERO) // observe withdrawal
            c.commit()
            val next = c.poll(ZERO)
            assertTrue(announced in c.assignment())
            val afterGen = scalar("SELECT generation FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=${announced.partition}").toLong()
            assertEquals(beforeGen, afterGen)
            assertTrue(next.isNotEmpty())
        }
    }

    @Test fun `lease retirement clears latched handover deadlines before rejoin`() {
        val t = create(TopicConfig("retire-dl", 2))
        publish(t, 4)
        val events = mutableListOf<String>()
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) { events.add("assigned:${partitions.size}") }
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { events.add("revoked:${partitions.size}") }
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) { events.add("lost:${partitions.size}") }
        }
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t, listener)
            c.poll(short)
            c.poll(short)
            val peer = Membership(source, config(), listOf(t))
            val other = peer.join()
            c.poll(ZERO) // revokes announced partition and latches deadline
            peer.rebalance(other)
            val beforeGens = listOf(0, 1).map {
                scalar("SELECT generation FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=$it").toLong()
            }
            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
            events.clear()
            c.poll(ZERO) // retires, fires lost, rejoins and fires assigned
            assertEquals(listOf("lost:1", "assigned:2"), events)
            assertEquals(2, c.assignment().size)
            val afterGens = listOf(0, 1).map {
                scalar("SELECT generation FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=$it").toLong()
            }
            assertEquals(beforeGens.map { it + 1 }, afterGens)
            c.commit()
            assertTrue(c.poll(ZERO).isNotEmpty())
            assertEquals(2, c.assignment().size)
        }
    }

    @Test fun `pending release prevents local drain of another partition`() {
        val t = create(TopicConfig("drain-rel", 2))
        publish(t, 4)
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1 }).use { c ->
            c.subscribe(t)
            c.commit(c.poll(short))
            val peer = Membership(source, config(), listOf(t))
            val other = peer.join()
            try {
                val announced = TopicPartition(t, scalar("SELECT partition_id FROM jpgmq.assignments WHERE topic_id=${t.id} AND next_member_id IS NOT NULL").toInt())
                // Observe the announcement on the settled partition while the other partition stays buffered.
                c.seek(announced, c.committed(announced))
                switcher.sticky = object : Intercept(source) {
                    override fun execute(connection: Connection, statement: PreparedStatement): ResultSet =
                        connection.createStatement().use { it.executeQuery("SELECT 1/0") }
                }
                assertThrows(SQLException::class.java) { c.poll(ZERO) }
                switcher.sticky = null
                c.poll(ZERO)
                assertEquals(
                    other.id.toString(),
                    scalar("SELECT member_id FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=${announced.partition}"),
                )
            } finally {
                switcher.sticky = null
                peer.rebalance(other)
            }
        }
    }

    @Test fun `staged read error suppresses readiness of other compacted partitions`() {
        val compact = create(TopicConfig("ready-c", 1) { cleanupPolicy = CleanupPolicy.COMPACT })
        val timed = create(TopicConfig("ready-t", 1))
        topic = timed
        publish(compact, 1)
        publish(timed, 4)
        db.execute("UPDATE jpgmq.topics SET next_run='infinity', idle_leaf=NULL")
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(listOf(compact, timed))
            val cp = TopicPartition(compact, 0)
            val tp = TopicPartition(timed, 0)
            c.poll(short) // join and deliver first record
            c.commit()
            c.pause(listOf(tp))
            while (!c.isCaughtUp(cp)) {
                val b = c.poll(ZERO)
                if (b.isNotEmpty()) c.commit(b)
            }
            assertTrue(c.isCaughtUp(cp))
            assertTrue(c.isCaughtUp())
            c.resume(listOf(tp))
            c.seekToBeginning(tp)
            c.poll(short) // deliver tp:0
            rotate()
            expire(0)
            assertEquals(timed.id, maintain(source))
            assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertFalse(c.isCaughtUp(cp))
            assertFalse(c.isCaughtUp())
        }
    }

    @Test fun `failed ownership recheck does not allow stale local drain`() {
        val t = create(TopicConfig("recheck-fail", 1))
        publish(t, 4)
        val beat = CountDownLatch(1)
        val releaseBeat = CountDownLatch(1)
        val switcher = Switch(source)
        val heartbeat = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (statement.toString().contains("UPDATE jpgmq.members")) {
                    beat.countDown()
                    releaseBeat.pass()
                }
                return statement.executeQuery()
            }
        }
        try {
            Consumer(switcher, config {
                maxPollRecords = 1
                sessionTimeout = Duration.ofMillis(300)
                maxPollInterval = Duration.ofSeconds(10)
            }).use { c ->
                c.subscribe(t)
                assertEquals(listOf(0L), c.poll(short).map { it.offset })
                // The initial fetch can clear a recheck requested just after joining.
                switcher.sticky = heartbeat
                beat.pass()
                val peer = Membership(source, config(), listOf(t))
                db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                val other = peer.join()
                try {
                    switcher.next = object : Intercept(source) {
                        override fun execute(connection: Connection, statement: PreparedStatement): ResultSet =
                            connection.createStatement().use { it.executeQuery("SELECT 1/0") }
                    }
                    assertThrows(SQLException::class.java) { c.poll(ZERO) }
                    // Immediately poll within the refreshed heartbeatInterval: must recheck DB, not drain offset 1 locally.
                    assertTrue(c.poll(ZERO).isEmpty())
                    assertTrue(c.assignment().isEmpty())
                } finally {
                    releaseBeat.countDown()
                    peer.rebalance(other)
                }
            }
        } finally {
            releaseBeat.countDown()
        }
    }

    @Test fun `external saved offset change at the same generation invalidates the run`() {
        val t = create(TopicConfig("ext-k", 1))
        publish(t, 4)
        val p = TopicPartition(t, 0)
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            assertEquals(listOf(0L), c.poll(short).map { it.offset })
            db.execute("UPDATE jpgmq.assignments SET position=2 WHERE topic_id=${t.id}")
            val next = c.poll(short)
            assertEquals(listOf(2L), next.map { it.offset })
            assertEquals(2L, c.committed(p))
        }
    }

    @Test fun `DataLossException is consumed on throw and poll recovers when head catches up`() {
        val t = create(TopicConfig("loss-once", 1))
        publish(t, 2)
        val p = TopicPartition(t, 0)
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            c.poll(short)
            c.seek(p, 3L)
            assertThrows(DataLossException::class.java) { c.poll(ZERO) }
            publish(t, 1) // head reaches 3
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `DataLossException resets uncommitted deliveries and retires tokens`() {
        val t = create(TopicConfig("loss-reset", 1))
        publish(t, 2)
        val p = TopicPartition(t, 0)
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            val b0 = c.poll(short)
            assertEquals(1L, c.position(p))
            db.execute("UPDATE jpgmq.heads SET next_offset=0 WHERE topic_id=${t.id}")
            assertThrows(DataLossException::class.java) { c.poll(ZERO) }
            assertEquals(0L, c.position(p))
            assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { c.commit(b0) }.outcome)
        }
    }

    @Test fun `pausing a gapped partition clears its staged ExpiredMessagesException`() {
        val t = create(TopicConfig("pause-gap", 1))
        topic = t
        db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
        publish(t, 4)
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            c.poll(short)
            rotate()
            expire(0)
            assertEquals(t.id, maintain(source))
            assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            c.pause(c.assignment())
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `resuming a revoked partition keeps it suppressed from reads`() {
        val t0 = create(TopicConfig("sup-a", 1))
        val t1 = create(TopicConfig("sup-b", 1))
        topic = t1
        db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
        publish(t0, 4)
        publish(t1, 4)
        val listener = object : ConsumerRebalanceListener {}
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(listOf(t0, t1), listener)
            c.poll(short)
            c.poll(short)
            val p1 = TopicPartition(t1, 0)
            val peer = Membership(source, config(), listOf(t0, t1))
            val other = peer.join()
            c.poll(ZERO) // revokes p1 and latches deadline
            peer.rebalance(other) // withdraws DB announcement while p1 stays latched
            c.resume(listOf(p1))
            rotate()
            expire(0)
            assertEquals(t1.id, maintain(source))
            // p1 must stay suppressed so poll delivers t0 instead of throwing ExpiredMessagesException for p1.
            val batch = c.poll(ZERO)
            assertTrue(batch.all { it.topic == t0 })
        }
    }

    @Test fun `close restores bare commit permission for onPartitionsRevoked after reset`() {
        val t = create(TopicConfig("close-perm", 1))
        publish(t, 2)
        var committedInRevoke = false
        lateinit var consumer: Consumer
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) = Unit
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                consumer.commit()
                committedInRevoke = true
            }
        }
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            consumer = c
            c.subscribe(t, listener)
            val b0 = c.poll(short)
            assertThrows(IllegalStateException::class.java) {
                c.commit(b0) { throw IllegalStateException("roll back") }
            }
        }
        assertTrue(committedInRevoke)
    }

    @Test fun `write after an abandoned read preserves deferred pause`() {
        val t = create(TopicConfig("write-pause", 1))
        publish(t, 4)
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            val b0 = c.poll(short)
            val p = b0.single().topicPartition
            val gate = FetchGate(source)
            switcher.next = gate
            try {
                assertTrue(c.poll(Duration.ofNanos(1)).isEmpty())
                gate.entered.pass()
                c.pause(listOf(p))
            } finally { gate.proceed.countDown() }
            c.commit(b0)
            assertEquals(setOf(p), c.paused())
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }

    @Test fun `effects block inside a rebalance callback cannot nest consumer calls`() {
        val t = create(TopicConfig("cb-nest", 1))
        publish(t, 2)
        var checked = false
        lateinit var consumer: Consumer
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                consumer.seekToBeginning(partitions) {
                    assertThrows(IllegalStateException::class.java) { consumer.assignment() }
                    checked = true
                }
            }
        }
        Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            consumer = c
            c.subscribe(t, listener)
            c.poll(short)
        }
        assertTrue(checked)
    }

    @Test fun `failed fetch still publishes resolved state in snapshot`() {
        val t = create(TopicConfig("fail-snap", 1))
        publish(t, 2)
        val p = TopicPartition(t, 0)
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            c.poll(short)
            switcher.sticky = LostReplies(source).apply {
                loseWrite = true
                recoveries = 1
            }
            try {
                assertEquals(UNKNOWN, assertThrows(CommitException::class.java) { c.commit() }.outcome)
            } finally { switcher.sticky = null }
            assertEquals(0L, c.committed(p))
            // Allow recovery SQL to succeed, then fail the read SQL.
            val count = AtomicInteger()
            switcher.sticky = object : Intercept(source) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    if (count.incrementAndGet() >= 2) {
                        return connection.createStatement().use { it.executeQuery("SELECT 1/0") }
                    }
                    return statement.executeQuery()
                }
            }
            try {
                assertThrows(SQLException::class.java) { c.poll(ZERO) }
            } finally { switcher.sticky = null }
            assertEquals(1L, c.committed(p))
        }
    }

    @Test fun `close with a positive timeout stops a waiting poll immediately`() {
        val t = create(TopicConfig("close-wake", 1))
        val entered = CountDownLatch(1)
        val proceed = CountDownLatch(1)
        val gate = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                val rows = statement.executeQuery()
                if ("WITH me AS" in statement.toString()) {
                    entered.countDown()
                    check(proceed.await(30, SECONDS)) { "Gate timed out" }
                }
                return rows
            }
        }
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t)
            assertTrue(c.poll(ZERO).isEmpty()) // join
            switcher.next = gate
            val polling = FutureTask {
                val error = assertThrows(IllegalStateException::class.java) { c.poll(Duration.ofSeconds(60)) }
                assertTrue("Consumer closed" in error.message.orEmpty(), error.message)
            }
            Thread.startVirtualThread(polling)
            try {
                entered.pass()
                val closing = FutureTask { c.close(Duration.ofSeconds(30)) }
                Thread.startVirtualThread(closing)
                // Close must enter CLOSING and wake poll while the gated fetch is still blocked.
                polling.get(15, SECONDS)
                assertFalse(closing.isDone)
                proceed.countDown()
                closing.get(15, SECONDS)
            } finally {
                proceed.countDown()
            }
        }
    }

    @Test fun `close during a running poll still runs rebalance callbacks before leaving`() {
        val t = create(TopicConfig("close-cb", 2))
        val revoked = mutableSetOf<TopicPartition>()
        val lost = mutableSetOf<TopicPartition>()
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) { revoked.addAll(partitions) }
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) { lost.addAll(partitions) }
        }
        val gate = FetchGate(source)
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(t, listener)
            assertTrue(c.poll(ZERO).isEmpty())
            val assigned = c.assignment()
            assertEquals(2, assigned.size)
            switcher.next = gate
            val polling = FutureTask {
                val error = assertThrows(IllegalStateException::class.java) { c.poll(Duration.ofSeconds(60)) }
                assertTrue("Consumer closed" in error.message.orEmpty(), error.message)
            }
            Thread.startVirtualThread(polling)
            try {
                gate.entered.pass()
                val closing = FutureTask { c.close(Duration.ofSeconds(30)) }
                Thread.startVirtualThread(closing)
                polling.get(15, SECONDS)
                gate.proceed.countDown()
                closing.get(15, SECONDS)
            } finally {
                gate.proceed.countDown()
            }
            assertEquals(assigned, revoked)
            assertTrue(lost.isEmpty())
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.members"))
        }
    }

    @Test fun `timed-out close during a rebalance callback still lets the callback commit`() {
        val t = create(TopicConfig("close-busy", 2))
        publish(t, 2)
        val inRevoke = CountDownLatch(1)
        val proceedRevoke = CountDownLatch(1)
        val commitError = AtomicReference<Throwable?>()
        val revoked = mutableSetOf<TopicPartition>()
        lateinit var consumer: Consumer
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                revoked.addAll(partitions)
                inRevoke.countDown()
                proceedRevoke.pass()
                try { consumer.commit() } catch (e: Throwable) { commitError.set(e) }
            }
        }
        val peer = Membership(source, config(), listOf(t))
        var other: Member? = null
        try {
            Consumer(source, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
                consumer = c
                c.subscribe(t, listener)
                assertEquals(1, c.poll(short).size)
                assertEquals(1, c.poll(short).size)
                other = peer.join()
                val polling = FutureTask {
                    assertThrows(IllegalStateException::class.java) { c.poll(ZERO) }
                }
                Thread.startVirtualThread(polling)
                inRevoke.pass()
                assertThrows(TimeoutException::class.java) { c.close(ZERO) }
                proceedRevoke.countDown()
                polling.get(15, SECONDS)
                c.close(Duration.ofSeconds(15))
            }
            assertNull(commitError.get())
            val partition = revoked.single()
            assertEquals(
                "1",
                scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=${partition.partition}"),
            )
        } finally {
            proceedRevoke.countDown()
            other?.let { peer.rebalance(it) }
        }
    }

    @Test fun `read seeing a lost partition retires the old batch and buffered page`() {
        val t = create(TopicConfig("lost-retire", 2))
        publish(t, 4)
        val beat = CountDownLatch(1)
        val releaseBeat = CountDownLatch(1)
        val switcher = Switch(source)
        val heartbeat = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (statement.toString().contains("UPDATE jpgmq.members")) {
                    beat.countDown()
                    releaseBeat.pass()
                }
                return statement.executeQuery()
            }
        }
        val lost = mutableSetOf<TopicPartition>()
        var rejectedInLost = false
        lateinit var consumer: Consumer
        lateinit var staleBatch: ConsumerBatch
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                lost.addAll(partitions)
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { consumer.commit(staleBatch) }.outcome)
                rejectedInLost = true
            }
        }
        Consumer(switcher, config {
            maxPollRecords = 1
            sessionTimeout = Duration.ofMillis(600)
            maxPollInterval = Duration.ofSeconds(10)
        }).use { c ->
            try {
                consumer = c
                c.subscribe(t, listener)
                val b0 = c.poll(short)
                val b1 = c.poll(short)
                val p0 = b0.single().topicPartition
                val p1 = b1.single().topicPartition
                staleBatch = b1
                // Neither setup poll should consume the recheck for the loss below.
                switcher.sticky = heartbeat
                db.execute("UPDATE jpgmq.members SET lease_until=now() + interval '1 minute'")
                beat.pass()
                db.execute("UPDATE jpgmq.assignments SET member_id=NULL, generation=generation+1 WHERE topic_id=${t.id} AND partition_id=${p0.partition}")
                val afterLoss = c.poll(ZERO)
                assertEquals(setOf(p0), lost)
                assertTrue(rejectedInLost)
                assertEquals(listOf(p1 to 0L), afterLoss.map { it.topicPartition to it.offset })
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { c.commit(b0) }.outcome)
            } finally {
                releaseBeat.countDown()
            }
        }
    }

    @Test fun `close seeing a lost partition retires the old batch before callbacks`() {
        val t = create(TopicConfig("close-lost", 2))
        publish(t, 2)
        val lost = mutableSetOf<TopicPartition>()
        val revoked = mutableSetOf<TopicPartition>()
        var rejectedInLost = false
        var rejectedInRevoked = false
        lateinit var consumer: Consumer
        lateinit var staleBatch: ConsumerBatch
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                lost.addAll(partitions)
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { consumer.commit(staleBatch) }.outcome)
                rejectedInLost = true
            }

            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                revoked.addAll(partitions)
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { consumer.commit(staleBatch) }.outcome)
                rejectedInRevoked = true
            }
        }
        lateinit var p0: TopicPartition
        lateinit var p1: TopicPartition
        Consumer(source, config { maxPollRecords = 1 }).use { c ->
            consumer = c
            c.subscribe(t, listener)
            val b0 = c.poll(short)
            val b1 = c.poll(short)
            p0 = b0.single().topicPartition
            p1 = b1.single().topicPartition
            staleBatch = b1
            db.execute("UPDATE jpgmq.assignments SET member_id=NULL, generation=generation+1 WHERE topic_id=${t.id} AND partition_id=${p0.partition}")
            c.close()
        }
        assertEquals(setOf(p0), lost)
        assertEquals(setOf(p1), revoked)
        assertTrue(rejectedInLost)
        assertTrue(rejectedInRevoked)
        assertEquals("0", scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${t.id} AND partition_id=${p1.partition}"))
    }

    @Test fun `bare commit is rejected in onPartitionsLost after losing unfinished work`() {
        val t = create(TopicConfig("lost-bare", 1))
        publish(t, 2)
        var lostCalled = false
        lateinit var consumer: Consumer
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                lostCalled = true
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { consumer.commit() }.outcome)
            }
        }
        val switcher = Switch(source)
        Consumer(switcher, config { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            consumer = c
            c.subscribe(t, listener)
            assertEquals(listOf(0L), c.poll(short).map { it.offset })
            db.execute("UPDATE jpgmq.assignments SET member_id=NULL, generation=generation+1 WHERE topic_id=${t.id}")
            val gate = FetchGate(source)
            switcher.next = gate
            try {
                assertTrue(c.poll(Duration.ofNanos(1)).isEmpty())
                gate.entered.pass()
            } finally {
                gate.proceed.countDown()
            }
            c.poll(ZERO)
            assertTrue(lostCalled)
        }
    }

    @Test fun `one blocked renewal keeps the same owner and uncommitted work`() {
        publish(topic, 1)
        val attempts = AtomicInteger()
        val cancelled = CountDownLatch(1)
        val retried = CountDownLatch(1)
        val pool = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if ("SET lease_until" !in statement.toString()) return statement.executeQuery()
                return when (attempts.incrementAndGet()) {
                    // Start from a full lease after the first successful heartbeat.
                    2 -> source.connection.use { gate ->
                        gate.autoCommit = false
                        gate.createStatement().use { it.execute("SELECT FROM jpgmq.members FOR UPDATE") }
                        try {
                            statement.executeQuery()
                        } catch (error: SQLException) {
                            if (error.sqlState == "57014") cancelled.countDown()
                            throw error
                        } finally { gate.rollback() }
                    }
                    3 -> statement.executeQuery().also { retried.countDown() }
                    else -> statement.executeQuery()
                }
            }
        }
        Consumer(pool, config {
            sessionTimeout = Duration.ofMillis(1500)
            requestTimeout = Duration.ofSeconds(1)
        }).use { c ->
            c.subscribe(topic)
            val batch = c.poll(ZERO)
            assertEquals(4, batch.size)
            val owner = scalar("SELECT member_id FROM jpgmq.members")
            cancelled.pass()
            retried.pass()
            assertEquals("t", scalar("SELECT lease_until > clock_timestamp() FROM jpgmq.members"))
            assertTrue(c.poll(ZERO).isEmpty())
            assertEquals(owner, scalar("SELECT member_id FROM jpgmq.members"))
            assertEquals(4, c.assignment().size)
            c.commit(batch)
        }
    }

    @Test fun `local drain stops after one heartbeat interval when heartbeats hang`() {
        val t = create(TopicConfig("drain-hb", 1))
        publish(t, 5)
        val beat = CountDownLatch(1)
        val releaseBeat = CountDownLatch(1)
        val switcher = Switch(source)
        switcher.sticky = object : Intercept(source) {
            override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                if (statement.toString().contains("UPDATE jpgmq.members")) {
                    beat.countDown()
                    releaseBeat.pass()
                }
                return statement.executeQuery()
            }
        }
        val peer = Membership(source, config(), listOf(t))
        var other: Member? = null
        Consumer(switcher, config {
            maxPollRecords = 1
            sessionTimeout = Duration.ofMillis(300)
            maxPollInterval = Duration.ofSeconds(10)
        }).use { c ->
            try {
                c.subscribe(t)
                assertEquals(listOf(0L), c.poll(short).map { it.offset })
                beat.pass()
                // Run one fetch to clear recheck while leaving buffered records and the heartbeat thread hung.
                assertEquals(1, c.poll(ZERO).size)
                val checkedAt = System.nanoTime()
                db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                other = peer.join()
                val waitNanos = Duration.ofMillis(120).toNanos()
                while (System.nanoTime() - checkedAt < waitNanos) Thread.sleep(5)
                assertTrue(c.poll(ZERO).isEmpty())
                assertTrue(c.assignment().isEmpty())
            } finally {
                releaseBeat.countDown()
                other?.let { peer.rebalance(it) }
            }
        }
    }

    @Test fun `resuming a paused partition does not mark an abandoned fetch page checked`() {
        val t = create(TopicConfig("resume-unchk", 2))
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(t, null, byteArrayOf(0), partition = 0))
            for (i in 0 until 4) writer.publish(PublishRecord(t, null, byteArrayOf(i.toByte()), partition = 1))
        }
        val switcher = Switch(source)
        val peer = Membership(source, config(), listOf(t))
        var other: Member? = null
        try {
            Consumer(switcher, config { maxPollRecords = 1 }).use { c ->
                c.subscribe(t)
                val b0 = c.poll(short)
                val p0 = b0.single().topicPartition
                assertEquals(0, p0.partition)
                val p1 = TopicPartition(t, 1)
                c.pause(listOf(p1))
                Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                    writer.publish(PublishRecord(t, null, byteArrayOf(1), partition = 0))
                    writer.publish(PublishRecord(t, null, byteArrayOf(2), partition = 0))
                }
                val gate = FetchGate(source)
                switcher.next = gate
                try {
                    assertTrue(c.poll(Duration.ofNanos(1)).isEmpty())
                    gate.entered.pass()
                    c.resume(listOf(p1))
                    db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                    other = peer.join()
                } finally {
                    gate.proceed.countDown()
                }
                assertTrue(c.poll(ZERO).isEmpty())
                assertTrue(c.assignment().isEmpty())
            }
        } finally {
            other?.let { peer.rebalance(it) }
        }
    }

    @Test fun `records fetched alongside a gap on another partition are delivered before the gap`() {
        val t = create(TopicConfig("gap-order", 2))
        db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
        Consumer(source, config { maxPollRecords = 1 }).use { c ->
            c.subscribe(t)
            assertTrue(c.poll(ZERO).isEmpty())
            publish(t, 2)
            db.execute("DELETE FROM jpgmq.log_${t.id} WHERE partition_id=1")
            val p0 = TopicPartition(t, 0)
            val p1 = TopicPartition(t, 1)
            assertEquals(listOf(p0 to 0L), c.poll(ZERO).map { it.topicPartition to it.offset })
            assertEquals(listOf(p0 to 1L), c.poll(ZERO).map { it.topicPartition to it.offset })
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(p1, gap.topicPartition)
            assertEquals(0L, gap.from)
            assertEquals(2L, gap.until)
        }
    }

    @Test fun `resuming inside a rebalance callback still rechecks membership before draining`() {
        val t = create(TopicConfig("notify-chk", 2))
        publish(t, 4)
        val peer = Membership(source, config(), listOf(t))
        var other: Member? = null
        val lost = mutableSetOf<TopicPartition>()
        lateinit var kept: TopicPartition
        var triggered = false
        lateinit var consumer: Consumer
        val listener = object : ConsumerRebalanceListener {
            override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                if (triggered) return
                triggered = true
                val revoked = partitions.single()
                kept = TopicPartition(t, 1 - revoked.partition)
                consumer.resume(listOf(kept))
                db.execute("UPDATE jpgmq.members SET lease_until='-infinity' WHERE member_id<>'${other!!.id}'")
                peer.rebalance()
                throw IllegalStateException("stop callback")
            }

            override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
                lost.addAll(partitions)
            }
        }
        try {
            Consumer(source, config { maxPollRecords = 1 }).use { c ->
                consumer = c
                c.subscribe(t, listener)
                assertEquals(1, c.poll(short).size)
                assertEquals(1, c.poll(short).size)
                c.pause(c.assignment())
                other = peer.join()
                assertThrows(IllegalStateException::class.java) { c.poll(ZERO) }
                assertTrue(c.poll(ZERO).isEmpty())
                assertTrue(c.assignment().isEmpty())
                assertTrue(kept in lost)
            }
        } finally {
            other?.let { peer.rebalance(it) }
        }
    }

    private fun keyFor(t: Topic, partition: Int): ByteArray =
        generateSequence(0) { it + 1 }.map { "k-$it".toByteArray() }
            .first { (murmur2(it) and Int.MAX_VALUE) % t.config.partitions == partition }

    private fun forgetCompacted(t: Topic, partitions: Collection<Int>, until: Long) {
        topic = t
        db.execute("UPDATE jpgmq.topics SET next_run='infinity', idle_leaf=NULL")
        rotate()
        val list = partitions.joinToString(",")
        repeat(12) {
            if (scalar("SELECT bool_and(forgotten_to=$until) FROM jpgmq.floors WHERE topic_id=${t.id} AND partition_id IN ($list)") == "t") {
                db.execute("UPDATE jpgmq.topics SET next_run='infinity', idle_leaf=NULL")
                return
            }
            maintain(source)
        }
        assertEquals(
            "t",
            scalar("SELECT bool_and(forgotten_to=$until) FROM jpgmq.floors WHERE topic_id=${t.id} AND partition_id IN ($list)"),
        )
        db.execute("UPDATE jpgmq.topics SET next_run='infinity', idle_leaf=NULL")
    }

    private fun assertGapStays(
        c: Consumer,
        p: TopicPartition,
        last: ConsumerBatch,
        group: String,
        topics: List<Topic>,
        expectedPos: Long = 1L,
        expectedUntil: Long = 2L,
    ) {
        assertEquals(expectedPos, c.position(p), "position moved past unresolved gap on $p")
        assertFalse(c.isCaughtUp(p), "isCaughtUp falsely true on unresolved gap $p")
        c.commit(last)
        assertEquals(expectedPos, c.committed(p), "committed moved past unresolved gap on $p")
        assertEquals(
            expectedPos.toString(),
            scalar("SELECT position FROM jpgmq.assignments WHERE topic_id=${p.topic.id} AND partition_id=${p.partition}"),
            "saved DB position moved past unresolved gap on $p",
        )
        var reported: ExpiredMessagesException? = null
        for (i in 0 until 6) {
            try {
                c.commit(c.poll(ZERO))
            } catch (error: ExpiredMessagesException) {
                if (error.topicPartition == p) {
                    reported = error
                    break
                }
            }
        }
        assertNotNull(reported, "gap on $p was not reported again")
        assertEquals(expectedPos, reported!!.from)
        assertEquals(expectedUntil, reported.until)
        c.close()

        Consumer(source, config(group) { maxPollRecords = 1 }).use { successor ->
            successor.subscribe(topics)
            var successorGap: ExpiredMessagesException? = null
            for (i in 0 until 6) {
                try {
                    successor.commit(successor.poll(ZERO))
                } catch (error: ExpiredMessagesException) {
                    if (error.topicPartition == p) {
                        successorGap = error
                        break
                    }
                }
            }
            assertNotNull(successorGap, "successor did not meet gap on $p")
            assertEquals(expectedPos, successorGap!!.from)
            assertEquals(expectedUntil, successorGap.until)
            assertEquals(expectedPos, successor.position(p))
            assertFalse(successor.isCaughtUp(p))
        }
    }

    @Test fun `unresolved compacted gap stays after pause and resume across read groups`() {
        val others = (0 until 4).map { create(TopicConfig("gap-a-other-$it", 1)) }
        val compact = create(TopicConfig("gap-a-compact", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val all = others + compact
        val p = TopicPartition(compact, 0)
        val other = TopicPartition(others[0], 0)
        publish(others[0], 2)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, "k1".toByteArray(), byteArrayOf(1)))
        }
        Consumer(source, config("gap-a") { maxPollRecords = 1; fetchMaxBytes = 1 }).use { c ->
            c.subscribe(all)
            c.commit(c.poll(ZERO))
            c.commit(c.poll(ZERO))
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                writer.publish(PublishRecord(compact, "k1".toByteArray(), null))
            }
            forgetCompacted(compact, listOf(0), 2)
            c.pause(listOf(other))
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(p, gap.topicPartition)
            assertEquals(1L, gap.from)
            assertEquals(2L, gap.until)
            c.pause(listOf(p))
            c.resume(listOf(p, other))
            val last = c.poll(ZERO)
            assertGapStays(c, p, last, "gap-a", all)
        }
    }

    @Test fun `unresolved compacted gap stays when set aside and resumed with local buffer`() {
        val compact = create(TopicConfig("gap-b", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val k0 = keyFor(compact, 0)
        val k1 = keyFor(compact, 1)
        val p0 = TopicPartition(compact, 0)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, k0, byteArrayOf(1)))
        }
        Consumer(source, config("gap-b") { maxPollRecords = 1 }).use { c ->
            c.subscribe(compact)
            c.commit(c.poll(ZERO))
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                writer.publish(PublishRecord(compact, k0, null))
            }
            forgetCompacted(compact, listOf(0), 2)
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                repeat(5) { i -> writer.publish(PublishRecord(compact, k1, byteArrayOf(i.toByte()))) }
            }
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(p0, gap.topicPartition)
            c.pause(listOf(p0))
            c.commit(c.poll(ZERO))
            c.resume(listOf(p0))
            val last = c.poll(ZERO)
            assertGapStays(c, p0, last, "gap-b", listOf(compact))
        }
    }

    @Test fun `restarting one of two compacted gaps in one read does not skip the other`() {
        val others = (0 until 4).map { create(TopicConfig("gap-c-other-$it", 1)) }
        val compact = create(TopicConfig("gap-c-compact", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val all = others + compact
        val k0 = keyFor(compact, 0)
        val k1 = keyFor(compact, 1)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, k0, byteArrayOf(1)))
            writer.publish(PublishRecord(compact, k1, byteArrayOf(1)))
        }
        val switcher = Switch(source)
        Consumer(switcher, config("gap-c") { maxPollRecords = 10 }).use { c ->
            c.subscribe(all)
            c.commit(c.poll(ZERO))
            c.commit(c.poll(ZERO))
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                writer.publish(PublishRecord(compact, k0, null))
                writer.publish(PublishRecord(compact, k1, null))
            }
            forgetCompacted(compact, listOf(0, 1), 2)
            var published = false
            switcher.sticky = object : Intercept(source) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
                    if (!published && "jpgmq.latest_${compact.id}" in statement.toString()) {
                        published = true
                        publish(others[0], 1)
                    }
                    return statement.executeQuery()
                }
            }
            val reported = try {
                assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }.topicPartition
            } finally {
                switcher.sticky = null
            }
            assertTrue(published)
            c.seekToBeginning(reported)
            val other = TopicPartition(compact, 1 - reported.partition)
            val last = c.poll(ZERO)
            assertGapStays(c, other, last, "gap-c", all)
        }
    }

    @Test fun `compacted gap paused in onPartitionsAssigned stays unresolved after resume`() {
        val compact = create(TopicConfig("gap-d", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val k0 = keyFor(compact, 0)
        val k1 = keyFor(compact, 1)
        val p0 = TopicPartition(compact, 0)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, k0, byteArrayOf(1)))
        }
        Consumer(source, config("gap-d") { maxPollRecords = 1 }).use { c ->
            c.subscribe(compact)
            c.commit(c.poll(ZERO))
        }
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, k0, null))
        }
        forgetCompacted(compact, listOf(0), 2)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            repeat(5) { i -> writer.publish(PublishRecord(compact, k1, byteArrayOf(i.toByte()))) }
        }
        Consumer(source, config("gap-d") { maxPollRecords = 1 }).use { c ->
            c.subscribe(listOf(compact), object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    if (p0 in partitions) c.pause(listOf(p0))
                }
            })
            c.commit(c.poll(ZERO))
            c.resume(listOf(p0))
            val last = c.poll(ZERO)
            assertGapStays(c, p0, last, "gap-d", listOf(compact))
        }
    }

    @Test fun `compacted gap paused after timed-out poll stays unresolved after resume`() {
        val compact = create(TopicConfig("gap-e", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val k0 = keyFor(compact, 0)
        val k1 = keyFor(compact, 1)
        val p0 = TopicPartition(compact, 0)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, k0, byteArrayOf(1)))
        }
        val switcher = Switch(source)
        Consumer(switcher, config("gap-e") { maxPollRecords = 1 }).use { c ->
            c.subscribe(compact)
            c.commit(c.poll(ZERO))
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                writer.publish(PublishRecord(compact, k0, null))
            }
            forgetCompacted(compact, listOf(0), 2)
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                repeat(5) { i -> writer.publish(PublishRecord(compact, k1, byteArrayOf(i.toByte()))) }
            }
            val gate = FetchGate(source)
            switcher.next = gate
            try {
                assertTrue(c.poll(Duration.ofNanos(1)).isEmpty())
                gate.entered.pass()
                c.pause(listOf(p0))
            } finally {
                gate.proceed.countDown()
            }
            c.commit(c.poll(ZERO))
            c.resume(listOf(p0))
            val last = c.poll(ZERO)
            assertGapStays(c, p0, last, "gap-e", listOf(compact))
        }
    }

    @Test fun `allowed compacted skip still happens after pause in onPartitionsAssigned`() {
        val compact = create(TopicConfig("gap-f", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val p = TopicPartition(compact, 0)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, "k1".toByteArray(), byteArrayOf(1)))
            writer.publish(PublishRecord(compact, "k1".toByteArray(), null))
        }
        forgetCompacted(compact, listOf(0), 2)
        Consumer(source, config("gap-f") { maxPollRecords = 1 }).use { c ->
            c.subscribe(listOf(compact), object : ConsumerRebalanceListener {
                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    c.pause(partitions)
                }
            })
            c.poll(ZERO)
            c.resume(listOf(p))
            repeat(4) { c.commit(c.poll(ZERO)) }
            assertEquals(2L, c.position(p))
            assertTrue(c.isCaughtUp(p))
        }
    }

    @Test fun `allowed compacted skip happens without pause`() {
        val compact = create(TopicConfig("gap-g", 1) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val p = TopicPartition(compact, 0)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, "k1".toByteArray(), byteArrayOf(1)))
            writer.publish(PublishRecord(compact, "k1".toByteArray(), null))
        }
        forgetCompacted(compact, listOf(0), 2)
        Consumer(source, config("gap-g") { maxPollRecords = 1 }).use { c ->
            c.subscribe(compact)
            repeat(4) { c.commit(c.poll(ZERO)) }
            assertEquals(2L, c.position(p))
            assertTrue(c.isCaughtUp(p))
        }
    }

    @Test fun `thrown-away gap page does not latch a sibling partition skip ahead of fetched`() {
        val others = (0 until 4).map { create(TopicConfig("gap-sib-other-$it", 1)) }
        val compact = create(TopicConfig("gap-sib-compact", 2) {
            cleanupPolicy = CleanupPolicy.COMPACT
            deleteRetention = ZERO
            segments = 3
        })
        val all = others + compact
        val k0 = keyFor(compact, 0)
        val k1 = keyFor(compact, 1)
        val p0 = TopicPartition(compact, 0)
        val p1 = TopicPartition(compact, 1)
        val other = TopicPartition(others[0], 0)
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(compact, k0, byteArrayOf(1)))
            writer.publish(PublishRecord(compact, k0, null))
            writer.publish(PublishRecord(compact, k1, byteArrayOf(1)))
        }
        Consumer(source, config("gap-sib") { maxPollRecords = 10 }).use { c ->
            c.subscribe(all)
            c.commit(c.poll(ZERO))
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                writer.publish(PublishRecord(compact, k1, null))
            }
            forgetCompacted(compact, listOf(0, 1), 2)
            // Restart p0 so p0 has an allowed skip [0, 2) plus a record at offset 2, while p1 still has gap [1, 2).
            c.seekToBeginning(p0)
            Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
                writer.publish(PublishRecord(compact, k0, byteArrayOf(9)))
            }
            publish(others[0], 1)
            c.pause(listOf(other))
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(p1, gap.topicPartition)
            c.pause(listOf(p1))
            c.resume(listOf(other))
            // Deliver from group 0 only: p0 must not advance via a leaked skipTo from the thrown-away group 1 page.
            val batch = c.poll(ZERO)
            assertEquals(listOf(other to 0L), batch.map { it.topicPartition to it.offset })
            assertEquals(0L, c.position(p0))
            // Now read group 1: p0 performs its allowed skip and delivers offset 2 cleanly.
            val next = c.poll(ZERO)
            assertEquals(listOf(p0 to 2L), next.map { it.topicPartition to it.offset })
            c.commit(next)
            assertEquals(3L, c.position(p0))
            assertTrue(c.isCaughtUp(p0))
        }
    }

    private class Switch(private val source: DataSource) : DataSource by source {
        var next: DataSource? = null
        @Volatile var sticky: DataSource? = null
        override fun getConnection(): Connection = (next ?: sticky ?: source).also { next = null }.connection
    }
}
