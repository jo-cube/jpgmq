package io.github.jocube.jpgmq

import java.time.Duration
import java.util.UUID

public enum class InitialOffset { EARLIEST, LATEST }

public data class GroupConfig(
    public val name: String,
    public val initialOffset: InitialOffset = InitialOffset.LATEST,
    public val lease: Duration = Duration.ofSeconds(30),
) {
    init {
        require(groupNamePattern.matches(name) && name != "." && name != "..") { "Invalid consumer group name." }
        require(lease > Duration.ZERO && lease <= Duration.ofDays(1) && lease.nano % 1_000_000 == 0) {
            "Membership lease must be a whole number of milliseconds between 1 ms and 1 day."
        }
    }
}

internal data class ConsumerGroup(val id: Long, val topic: Topic, val config: GroupConfig)
internal data class GroupMember(val groupId: Long, val id: UUID)
internal data class PartitionOwnership(val partition: Int, val memberId: UUID, val generation: Long)

// Give remainder slots to members that can retain an existing partition. Keep lower partition IDs.
internal fun stickyOwners(owners: List<UUID?>, members: List<UUID>): List<UUID?> {
    if (members.isEmpty()) return List(owners.size) { null }
    val ordered = members.sortedBy(UUID::toString)
    val counts = ordered.associateWith { 0 }.toMutableMap()
    owners.forEach { owner -> if (owner != null && owner in counts) counts[owner] = counts.getValue(owner) + 1 }
    val base = owners.size / ordered.size
    val extra = ordered.sortedWith(compareByDescending<UUID> { counts.getValue(it) }.thenBy(UUID::toString))
        .take(owners.size % ordered.size).toSet()
    val remaining = ordered.associateWith { base + if (it in extra) 1 else 0 }.toMutableMap()
    val result = owners.map { owner ->
        if (owner != null && remaining.getOrDefault(owner, 0) > 0) {
            remaining[owner] = remaining.getValue(owner) - 1
            owner
        } else null
    }.toMutableList()
    var index = 0
    for (member in ordered) {
        repeat(remaining.getValue(member)) {
            while (result[index] != null) index++
            result[index++] = member
        }
    }
    return result
}

private val groupNamePattern = Regex("[A-Za-z0-9._-]{1,249}")
