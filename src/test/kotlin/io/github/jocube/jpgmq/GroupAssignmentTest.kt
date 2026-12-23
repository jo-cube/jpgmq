package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration
import java.util.Random
import java.util.UUID

class GroupAssignmentTest {
    private val members = (1L..12L).map { UUID(0, it) }

    @Test
    fun `group configuration defaults to latest and rejects invalid names and leases`() {
        assertEquals(AutoOffsetReset.LATEST, ConsumerConfig("g").autoOffsetReset)
        assertEquals(Duration.ofSeconds(45), ConsumerConfig("g").sessionTimeout)
        listOf("", ".", "..", "bad/name", "a".repeat(250), "é").forEach {
            assertThrows(IllegalArgumentException::class.java) { ConsumerConfig(it) }
        }
        listOf(Duration.ZERO, Duration.ofMillis(-1), Duration.ofNanos(1), Duration.ofDays(1).plusMillis(1)).forEach {
            assertThrows(IllegalArgumentException::class.java) { ConsumerConfig("g") { sessionTimeout = it } }
        }
        ConsumerConfig("a-._9") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            sessionTimeout = Duration.ofMillis(1)
        }
        ConsumerConfig("g") { sessionTimeout = Duration.ofDays(1) }
    }

    @Test
    fun `fetch wait caps the idle delay in positive whole milliseconds`() {
        assertEquals(Duration.ofMillis(500), ConsumerConfig("g").fetchMaxWait)
        ConsumerConfig("g") { fetchMaxWait = Duration.ofMillis(1) }
        for (wait in listOf(Duration.ZERO, Duration.ofNanos(1), Duration.ofDays(2))) {
            assertThrows(IllegalArgumentException::class.java) { ConsumerConfig("g") { fetchMaxWait = wait } }
        }
    }

    @Test
    fun `poll limit must fit in one request`() {
        ConsumerConfig("g") { maxPollRecords = 8192 }
        for (n in listOf(0, -1, 8193, Int.MAX_VALUE)) {
            assertThrows(IllegalArgumentException::class.java) { ConsumerConfig("g") { maxPollRecords = n } }
        }
    }

    @Test
    fun `joining and leaving moves only the necessary partitions`() {
        val a = members[0]
        val b = members[1]
        val c = members[2]
        val one = List(10) { a }
        val two = stickyOwners(one, listOf(a, b))
        assertEquals(5, one.zip(two).count { (old, next) -> old != next })
        val three = stickyOwners(two, listOf(c, b, a))
        assertEquals(3, two.zip(three).count { (old, next) -> old != next })
        assertEquals(listOf(4, 3, 3), members.take(3).map { member -> three.count { it == member } })
        val afterLeave = stickyOwners(three, listOf(a, b))
        assertEquals(3, three.zip(afterLeave).count { (old, next) -> old != next })
    }

    @Test
    fun `assignment is deterministic balanced sticky and achieves the maximum possible retention`() {
        val random = Random(9125)
        for (partitions in 0..40) {
            for (count in 1..10) {
                val active = members.take(count)
                val previous = List(partitions) { (members + null)[random.nextInt(members.size + 1)] }
                val next = stickyOwners(previous, active)
                assertEquals(next, stickyOwners(previous, active.reversed()))
                assertEquals(next, stickyOwners(next, active))
                assertTrue(next.all { it in active })
                val sizes = active.map { member -> next.count { it == member } }
                assertTrue(sizes.max() - sizes.min() <= 1)
                val base = partitions / count
                val remainder = partitions % count
                val counts = active.map { member -> previous.count { it == member } }
                val maximumRetained = counts.sumOf { minOf(it, base) } + minOf(remainder, counts.count { it > base })
                assertEquals(maximumRetained, previous.zip(next).count { (old, assigned) -> old == assigned })
            }
        }
    }

    @Test
    fun `remainders balance the total and retain the same holders on the next pass`() {
        val random = Random(918)
        repeat(500) {
            val subscribers = members.take(1 + random.nextInt(members.size))
            val owners = List(20) { List(1 + random.nextInt(9)) { members[random.nextInt(members.size)] } }
            fun share(previous: List<List<UUID?>>): List<List<UUID?>> {
                val totals = mutableMapOf<UUID, Int>()
                val result = previous.map { stickyOwners(it, subscribers.shuffled(random), totals) }
                assertTrue(totals.values.max() - totals.values.min() <= 1)
                return result
            }
            val balanced = share(owners)
            assertEquals(balanced, share(balanced))
        }
    }

    @Test
    fun `no active members leaves partitions unowned`() {
        assertEquals(listOf<UUID?>(null, null, null), stickyOwners(members.take(3), emptyList()))
        assertEquals(emptyList<UUID?>(), stickyOwners(emptyList(), members))
    }
}
