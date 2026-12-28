package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.time.Duration.ZERO
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS

internal open class RebuildTest : CompactFixture() {
    private fun lag(field: String) = scalar("SELECT $field FROM jpgmq.consumer_lag WHERE topic='state'")

    @Test fun `only a compacted nonempty assignment can qualify and inspection is local`() {
        consumer().use { c ->
            c.poll(ZERO)
            assertEquals(subscription.flatMap { t -> (0..3).map { TopicPartition(t, it) } }.toSet(), c.assignment())
            if (multiple) {
                assertTrue(c.isCaughtUp())
                assertFalse(c.isCaughtUp(TopicPartition(topic, 0)))
            } else {
                assertThrows(IllegalStateException::class.java) { c.isCaughtUp() }
                assertThrows(IllegalStateException::class.java) { c.isCaughtUp(TopicPartition(topic, 0)) }
            }
        }
        state()
        val pool = Intercept(source)
        consumer(pool).use { c ->
            assertFalse(c.isCaughtUp())
            assertTrue(c.assignment().isEmpty())
            assertTrue(c.poll(ZERO).isEmpty())
            pool.calls.set(0)
            assertEquals(setOf(TopicPartition(topic, 0)), c.assignment().filter { it.topic == topic }.toSet())
            assertTrue(c.isCaughtUp())
            assertTrue(c.isCaughtUp(TopicPartition(topic, 0)))
            assertThrows(IllegalArgumentException::class.java) { TopicPartition(topic, 1) }
            assertEquals(0, pool.calls.get())
        }
    }

    @Test fun `ignoring a wholly deleted interval permits the next effects and local readiness`() {
        state { deleteRetention = ZERO }
        put(item("gone", null))
        rotate()
        steps(3)
        consumer().use { c ->
            assertTrue(c.poll(ZERO).isEmpty())
            val ready = c.isCaughtUp()
            assertEquals("0", lag("position"))
            put(item("next"))
            c.commit(c.poll(ZERO)) { }
            assertTrue(ready)
            assertEquals("2", lag("position"))
        }
    }

    @Test fun `inspection after timeout does not join a hung worker`() {
        state()
        val pool = FetchGate(source)
        consumer(pool).use { c ->
            try {
                assertTrue(c.poll(Duration.ofMillis(100)).isEmpty())
                pool.entered.pass()
                val inspect = FutureTask { c.assignment() to c.isCaughtUp() }
                Thread.startVirtualThread(inspect)
                assertEquals(emptySet<TopicPartition>() to false, inspect.get(2, SECONDS))
            } finally { pool.proceed.countDown() }
            c.poll(ZERO)
            assertTrue(c.isCaughtUp())
        }
    }

    @Test fun `delivery cannot certify unacknowledged state`() {
        state()
        put(item("a"))
        consumer().use { c ->
            val batch = c.poll(ZERO)
            assertFalse(c.isCaughtUp())
            assertEquals("f", lag("caught_up"))
            c.commit(batch)
            assertTrue(c.isCaughtUp())
            put(item("b"))
            val next = c.poll(ZERO)
            assertFalse(c.isCaughtUp(TopicPartition(topic, 0)))
            c.commit(next)
            assertTrue(c.isCaughtUp())
        }
    }

    @Test fun `a faster cleaner moves the boundary beyond the acknowledged start target`() {
        state()
        put(item("initial"))
        consumer(limit = 1).use { c ->
            c.commit(c.poll(ZERO))
            assertTrue(c.isCaughtUp())
            put(item("a"), item("b"), item("c"))
            rotate()
            steps(2)
            repeat(2) { index ->
                c.commit(c.poll(ZERO))
                assertFalse(c.isCaughtUp())
                assertEquals("f", lag("caught_up"))
                assertEquals(2-index, lag("rebuild_distance").toInt())
            }
            c.commit(c.poll(ZERO))
            assertEquals("t", lag("caught_up"))
            assertTrue(c.isCaughtUp())
        }
    }

    @Test fun `takeover cannot resample the initial floor over a lost delete`() {
        state { deleteRetention = ZERO }
        put(item("a"))
        consumer().use { c -> c.commit(c.poll(ZERO)) }
        put(item("a", null))
        rotate()
        steps(3)
        consumer().use { c ->
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(1L, gap.from)
            assertEquals("0/1", lag("start_floor||'/'||start_target"))
            assertFalse(c.isCaughtUp())
            c.seekToBeginning(TopicPartition(topic, 0))
            val empty = c.poll(ZERO)
            assertTrue(empty.isEmpty())
            assertTrue(c.isCaughtUp())
            c.commit(empty)
            assertTrue(c.isCaughtUp())
            assertEquals("2/2/1", lag("start_floor||'/'||start_target||'/'||restarts"))
        }
    }

    @Test fun `partial effects roll back on takeover and the successor applies the full batch`() {
        state()
        db.execute("CREATE TABLE applied(k bigint PRIMARY KEY)")
        put(item("a"), item("b"))
        consumer().use { old ->
            val batch = old.poll(ZERO)
            consumer().use { fresh ->
                assertThrows(CommitException::class.java) {
                    old.commit(batch) { c ->
                        c.createStatement().use { it.execute("INSERT INTO applied VALUES(0)") }
                        db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                        fresh.poll(ZERO)
                    }
                }
                assertEquals("0", scalar("SELECT count(*) FROM applied"))
                assertFalse(fresh.isCaughtUp())
                fresh.seekToBeginning(TopicPartition(topic, 0))
                val again = fresh.poll(ZERO)
                assertEquals(listOf(0L, 1L), again.map { it.offset })
                fresh.commit(again) { c -> c.createStatement().use { it.execute("INSERT INTO applied VALUES (0),(1)") } }
                assertTrue(fresh.isCaughtUp())
            }
        }
    }

    @Test fun `latest and arbitrary seeks forfeit the claim through takeover`() {
        state()
        put(item("a"), item("b"))
        consumer(start = AutoOffsetReset.LATEST).use { c ->
            assertTrue(c.poll(ZERO).isEmpty())
            assertFalse(c.isCaughtUp())
            for (p in c.assignment()) c.seekToBeginning(p)
            c.commit(c.poll(ZERO))
            assertTrue(c.isCaughtUp())
            c.seek(TopicPartition(topic, 0), 0)
            c.commit(c.poll(ZERO))
            assertFalse(c.isCaughtUp())
            c.seekToBeginning(TopicPartition(topic, 0))
            c.seek(TopicPartition(topic, 0), 2)
            c.poll(ZERO)
            assertFalse(c.isCaughtUp())
        }
        consumer().use { c ->
            c.poll(ZERO)
            assertFalse(c.isCaughtUp())
            assertEquals("f", lag("caught_up"))
        }
    }

    @Test fun `age expiry before during and after a rebuild can leave extra values`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        put(item("before"), item("during"), item("after"))
        rotate()
        steps(2)
        fun expireKey(key: String) {
            db.execute("UPDATE $latest SET appended_at=now()-interval '9 days' WHERE key='$key'")
            wake()
            steps()
        }
        expireKey("before")
        consumer(limit = 1).use { c ->
            val first = c.poll(ZERO)
            assertEquals(1L, first.single().offset)
            expireKey("during")
            c.commit(first)
            assertFalse(c.isCaughtUp())
            val second = c.poll(ZERO)
            assertEquals(2L, second.single().offset)
            c.commit(second)
            assertTrue(c.isCaughtUp())
            expireKey("after")
            assertTrue(c.poll(ZERO).isEmpty())
            assertTrue(c.isCaughtUp())
            assertEquals("0", scalar("SELECT count(*) FROM $latest"))
            c.seekToBeginning(TopicPartition(topic, 0))
            assertEquals("3", lag("position"))
        }
    }

    @Test fun `a late publishing transaction enters the head only at commit`() {
        state()
        source.connection.use { tx ->
            tx.autoCommit = false
            Publisher(source).use { it.publish(tx, listOf(item("late"))) }
            consumer().use { c ->
                assertTrue(c.poll(ZERO).isEmpty())
                assertEquals("0", lag("start_target"))
                assertTrue(c.isCaughtUp())
                tx.commit()
                val batch = c.poll(ZERO)
                assertFalse(c.isCaughtUp())
                c.commit(batch)
                assertTrue(c.isCaughtUp())
            }
        }
    }

    @Test fun `an age floor crossing the checkpoint expires an unfinished rebuild`() {
        state { cleanupPolicy = CleanupPolicy.COMPACT_DELETE }
        put(item("a"), item("b"))
        consumer(limit = 1).use { c ->
            c.commit(c.poll(ZERO))
            assertFalse(c.isCaughtUp())
        }
        db.execute("UPDATE $log SET appended_at=now()-interval '9 days'")
        rotate()
        steps(3)
        consumer().use { c ->
            val gap = assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
            assertEquals(1L, gap.from)
            assertEquals(2L, gap.until)
            c.seekToBeginning(TopicPartition(topic, 0))
            assertTrue(c.poll(ZERO).isEmpty())
            assertTrue(c.isCaughtUp())
        }
    }
}
