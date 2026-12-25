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
                    writer.publish(PublishRecord(t, byteArrayOf(i.toByte()), key, partition = if (t.compacted) null else p))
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
            writer.publish(PublishRecord(compact, byteArrayOf(0), byteArrayOf(1)))
            writer.publish(PublishRecord(compact, null, byteArrayOf(1)))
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
            writer.publish(PublishRecord(t1, byteArrayOf(1), byteArrayOf(9)))
            writer.publish(PublishRecord(t1, null, byteArrayOf(9)))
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
        switcher.sticky = object : Intercept(source) {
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
                // Wait for the first heartbeat to set recheck = true, then hold it so no second heartbeat fires.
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
        switcher.sticky = object : Intercept(source) {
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
        try {
            Consumer(switcher, config {
                maxPollRecords = 1
                sessionTimeout = Duration.ofMillis(600)
                maxPollInterval = Duration.ofSeconds(10)
            }).use { c ->
                consumer = c
                c.subscribe(t, listener)
                val b0 = c.poll(short)
                val b1 = c.poll(short)
                val p0 = b0.single().topicPartition
                val p1 = b1.single().topicPartition
                staleBatch = b1
                db.execute("UPDATE jpgmq.members SET lease_until=now() + interval '1 minute'")
                beat.pass()
                db.execute("UPDATE jpgmq.assignments SET member_id=NULL, generation=generation+1 WHERE topic_id=${t.id} AND partition_id=${p0.partition}")
                val afterLoss = c.poll(ZERO)
                assertEquals(setOf(p0), lost)
                assertTrue(rejectedInLost)
                assertEquals(listOf(p1 to 0L), afterLoss.map { it.topicPartition to it.offset })
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { c.commit(b0) }.outcome)
            }
        } finally {
            releaseBeat.countDown()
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
        try {
            Consumer(switcher, config {
                maxPollRecords = 1
                sessionTimeout = Duration.ofMillis(300)
                maxPollInterval = Duration.ofSeconds(10)
            }).use { c ->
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
            }
        } finally {
            releaseBeat.countDown()
            other?.let { peer.rebalance(it) }
        }
    }

    @Test fun `resuming a paused partition does not mark an abandoned fetch page checked`() {
        val t = create(TopicConfig("resume-unchk", 2))
        Publisher(source, PublisherConfig { automaticCleanup = false }).use { writer ->
            writer.publish(PublishRecord(t, byteArrayOf(0), null, partition = 0))
            for (i in 0 until 4) writer.publish(PublishRecord(t, byteArrayOf(i.toByte()), null, partition = 1))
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
                    writer.publish(PublishRecord(t, byteArrayOf(1), null, partition = 0))
                    writer.publish(PublishRecord(t, byteArrayOf(2), null, partition = 0))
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

    private class Switch(private val source: DataSource) : DataSource by source {
        var next: DataSource? = null
        var sticky: DataSource? = null
        override fun getConnection(): Connection = (next ?: sticky ?: source).also { next = null }.connection
    }
}
