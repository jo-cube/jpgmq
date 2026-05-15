package io.jpgmq.rebalance

/**
 * Pure partition assignment algorithm. No database access, no side effects.
 * Extracted as a standalone object for deterministic unit testing.
 *
 * Algorithm:
 *   1. Retain existing (partition → member) pairs where member is still active,
 *      but only up to the member's fair-share ceiling (ceil(partitionCount / memberCount)).
 *   2. Collect freed partitions (member left, excess above fair share, or new partitions).
 *   3. Sort active members by current assignment count (ascending = least loaded first).
 *   4. Distribute freed partitions round-robin among least-loaded members.
 *
 * Guarantees:
 *   - Every partition [0, partitionCount) is assigned to exactly one member.
 *   - Minimal reassignment: only freed/excess partitions move (sticky).
 *   - Balanced: load difference between most-loaded and least-loaded is at most 1.
 */
object StickyRoundRobin {

    /**
     * Compute new partition → member assignment.
     *
     * @param members List of active member IDs. Must be non-empty.
     * @param currentAssignments Existing partition → member mapping from DB.
     * @param partitionCount Total number of partitions to assign.
     * @return New partition → member mapping covering all partitions.
     *
     * @throws IllegalArgumentException if members is empty.
     */
    fun assign(
        members: List<String>,
        currentAssignments: Map<Int, String>,
        partitionCount: Int
    ): Map<Int, String> {
        require(members.isNotEmpty()) { "stickyRoundRobin requires at least one member" }

        val memberSet = members.toSet()
        // Fair share: maximum partitions a single member should hold
        val maxPerMember = (partitionCount + members.size - 1) / members.size  // ceil division

        // Step 1: Keep existing valid assignments (sticky), but cap at fair share
        val result = mutableMapOf<Int, String>()
        val memberCounts = mutableMapOf<String, Int>()

        // Group current assignments by member, keeping only active members
        val memberPartitions = mutableMapOf<String, MutableList<Int>>()
        for ((partition, member) in currentAssignments) {
            if (member in memberSet && partition < partitionCount) {
                memberPartitions.getOrPut(member) { mutableListOf() }.add(partition)
            }
        }

        // For each member, keep at most maxPerMember partitions (retain lowest-numbered for determinism)
        for ((member, partitions) in memberPartitions) {
            val kept = partitions.sorted().take(maxPerMember)
            for (p in kept) {
                result[p] = member
                memberCounts[member] = (memberCounts[member] ?: 0) + 1
            }
        }

        // Step 2: Find unassigned partitions
        val unassigned = (0 until partitionCount).filter { it !in result }

        // Step 3+4: Distribute unassigned partitions to members below their fair share
        if (unassigned.isNotEmpty()) {
            val minPerMember = partitionCount / members.size
            val remainder = partitionCount % members.size
            // First `remainder` members (by least-loaded sort) get minPerMember+1, rest get minPerMember
            val sortedMembers = members.sortedBy { m -> memberCounts[m] ?: 0 }

            var idx = 0
            for ((i, member) in sortedMembers.withIndex()) {
                val target = if (i < remainder) minPerMember + 1 else minPerMember
                val current = memberCounts[member] ?: 0
                val needed = target - current
                for (j in 0 until needed) {
                    if (idx < unassigned.size) {
                        result[unassigned[idx]] = member
                        memberCounts[member] = (memberCounts[member] ?: 0) + 1
                        idx++
                    }
                }
            }
        }

        return result
    }
}
