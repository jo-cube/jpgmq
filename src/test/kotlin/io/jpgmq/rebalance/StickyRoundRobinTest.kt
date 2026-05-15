package io.jpgmq.rebalance

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class StickyRoundRobinTest {

    @Test
    fun `single member gets all partitions`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1"),
            currentAssignments = emptyMap(),
            partitionCount = 4
        )
        assertEquals(4, result.size)
        assertTrue(result.values.all { it == "m1" })
        assertEquals(setOf(0, 1, 2, 3), result.keys)
    }

    @Test
    fun `balanced distribution across two members`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2"),
            currentAssignments = emptyMap(),
            partitionCount = 4
        )
        assertEquals(4, result.size)
        val m1Count = result.values.count { it == "m1" }
        val m2Count = result.values.count { it == "m2" }
        assertEquals(2, m1Count)
        assertEquals(2, m2Count)
    }

    @Test
    fun `balanced distribution across three members with non-divisible partition count`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2", "m3"),
            currentAssignments = emptyMap(),
            partitionCount = 4
        )
        assertEquals(4, result.size)
        val counts = listOf("m1", "m2", "m3").map { m -> result.values.count { it == m } }
        // At most 1 difference between max and min load
        assertTrue(counts.max() - counts.min() <= 1)
    }

    @Test
    fun `sticky retention - member leave frees only their partitions`() {
        // Initial state: m1 has 0,1 and m2 has 2,3
        val existing = mapOf(0 to "m1", 1 to "m1", 2 to "m2", 3 to "m2")

        // m2 leaves — only m1 remains
        val result = StickyRoundRobin.assign(
            members = listOf("m1"),
            currentAssignments = existing,
            partitionCount = 4
        )

        // m1 keeps its original partitions 0,1 + gets freed ones 2,3
        assertEquals(4, result.size)
        assertTrue(result.values.all { it == "m1" })
        // Sticky: partitions 0 and 1 remain with m1
        assertEquals("m1", result[0])
        assertEquals("m1", result[1])
    }

    @Test
    fun `sticky retention - new member gets freed partitions from balanced set`() {
        // Initial state: m1 has all 4 partitions
        val existing = mapOf(0 to "m1", 1 to "m1", 2 to "m1", 3 to "m1")

        // m2 joins — algorithm caps m1 at fair share (ceil(4/2)=2), frees the rest for m2
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2"),
            currentAssignments = existing,
            partitionCount = 4
        )

        assertEquals(4, result.size)
        val m1Count = result.values.count { it == "m1" }
        val m2Count = result.values.count { it == "m2" }
        // Balanced: each member gets 2 partitions
        assertEquals(2, m1Count)
        assertEquals(2, m2Count)
        // Sticky: m1 retains its lowest-numbered partitions (0, 1)
        assertEquals("m1", result[0])
        assertEquals("m1", result[1])
        assertEquals("m2", result[2])
        assertEquals("m2", result[3])
    }

    @Test
    fun `new member assignment from empty state (initial assignment)`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2"),
            currentAssignments = emptyMap(),
            partitionCount = 4
        )
        assertEquals(4, result.size)
        // Both members should get 2 each
        val m1Count = result.values.count { it == "m1" }
        val m2Count = result.values.count { it == "m2" }
        assertEquals(2, m1Count)
        assertEquals(2, m2Count)
    }

    @Test
    fun `member leaving frees partitions that are redistributed`() {
        // m1 has 0,1 and m2 has 2,3 — m2 leaves
        val existing = mapOf(0 to "m1", 1 to "m1", 2 to "m2", 3 to "m2")

        val result = StickyRoundRobin.assign(
            members = listOf("m1"),
            currentAssignments = existing,
            partitionCount = 4
        )

        // m1 keeps 0,1 (sticky) and picks up freed 2,3
        assertEquals(4, result.size)
        assertEquals("m1", result[0])
        assertEquals("m1", result[1])
        assertEquals("m1", result[2])
        assertEquals("m1", result[3])
    }

    @Test
    fun `more members than partitions - some get zero`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2", "m3", "m4", "m5"),
            currentAssignments = emptyMap(),
            partitionCount = 3
        )
        assertEquals(3, result.size)
        assertEquals(setOf(0, 1, 2), result.keys)
        // All partitions assigned, at least some members have zero
        val counts = listOf("m1", "m2", "m3", "m4", "m5").map { m ->
            result.values.count { it == m }
        }
        // At most 1 partition per member (since 3 partitions / 5 members)
        assertTrue(counts.max() <= 1)
        // Exactly 3 members have 1 partition, 2 have 0
        assertEquals(3, counts.count { it == 1 })
        assertEquals(2, counts.count { it == 0 })
    }

    @Test
    fun `empty members list throws`() {
        assertThrows<IllegalArgumentException> {
            StickyRoundRobin.assign(
                members = emptyList(),
                currentAssignments = emptyMap(),
                partitionCount = 4
            )
        }
    }

    @Test
    fun `partition count zero returns empty map`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1"),
            currentAssignments = emptyMap(),
            partitionCount = 0
        )
        assertTrue(result.isEmpty())
    }

    @Test
    fun `assignments for removed partitions are dropped`() {
        // Topic was shrunk from 4 to 2 partitions
        val existing = mapOf(0 to "m1", 1 to "m1", 2 to "m1", 3 to "m1")

        val result = StickyRoundRobin.assign(
            members = listOf("m1"),
            currentAssignments = existing,
            partitionCount = 2
        )

        assertEquals(2, result.size)
        assertEquals(setOf(0, 1), result.keys)
    }

    @Test
    fun `round-robin distributes to least loaded first`() {
        // m1 already has partitions 0,1 — m2 and m3 have nothing
        // New rebalance with empty state (all freed)
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2", "m3"),
            currentAssignments = emptyMap(),
            partitionCount = 6
        )
        // Each gets 2
        val counts = listOf("m1", "m2", "m3").map { m -> result.values.count { it == m } }
        assertTrue(counts.all { it == 2 })
    }

    @Test
    fun `all partitions covered - no gaps`() {
        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m2"),
            currentAssignments = emptyMap(),
            partitionCount = 10
        )
        assertEquals((0 until 10).toSet(), result.keys)
    }

    @Test
    fun `stale member in current assignments is treated as freed`() {
        // m2 was removed (not in members list) — their partitions are freed
        val existing = mapOf(0 to "m1", 1 to "m1", 2 to "m2", 3 to "m2")

        val result = StickyRoundRobin.assign(
            members = listOf("m1", "m3"),
            currentAssignments = existing,
            partitionCount = 4
        )

        // m1 keeps 0,1 (sticky, at fair share of 2); freed 2,3 go to m3 (needs 2)
        assertEquals("m1", result[0])
        assertEquals("m1", result[1])
        assertEquals("m3", result[2])
        assertEquals("m3", result[3])
    }
}
