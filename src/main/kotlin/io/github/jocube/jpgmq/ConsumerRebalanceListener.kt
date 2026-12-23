package io.github.jocube.jpgmq

import java.sql.SQLException

/** Synchronous notifications on the thread calling [Consumer.poll] or [Consumer.close]. */
public interface ConsumerRebalanceListener {
    /** Initialize local state before delivery. Seeking and pausing are allowed. */
    @Throws(SQLException::class)
    public fun onPartitionsAssigned(partitions: Collection<TopicPartition>): Unit = Unit

    /** Finish work while the assignments can still be committed. */
    @Throws(SQLException::class)
    public fun onPartitionsRevoked(partitions: Collection<TopicPartition>): Unit = Unit

    /** Ownership ended without a handover. Override to discard state without committing. */
    @Throws(SQLException::class)
    public fun onPartitionsLost(partitions: Collection<TopicPartition>): Unit = onPartitionsRevoked(partitions)
}

internal enum class Notice { LOST, REVOKED, ASSIGNED }

// One stage per poll in this order. Revalidate after user code, even when
// the callback did nothing. A new earlier event belongs to the next poll.
internal class Notifications(private val listener: ConsumerRebalanceListener) {
    val lost = mutableSetOf<TopicPartition>()
    val fresh = mutableSetOf<TopicPartition>()
    val revoked = mutableSetOf<TopicPartition>()

    fun forget(p: TopicPartition, involuntary: Boolean) {
        if (involuntary && p !in revoked) lost.add(p)
        fresh.remove(p)
        revoked.remove(p)
    }

    fun notify(which: Notice, giving: Set<TopicPartition>) {
        when (which) {
            Notice.LOST -> {
                listener.onPartitionsLost(java.util.Set.copyOf(lost))
                lost.clear()
            }
            Notice.REVOKED -> {
                val partitions = java.util.Set.copyOf(giving - revoked)
                listener.onPartitionsRevoked(partitions)
                revoked.addAll(partitions)
                fresh.removeAll(partitions)
            }
            Notice.ASSIGNED -> {
                listener.onPartitionsAssigned(java.util.Set.copyOf(fresh))
                fresh.clear()
            }
        }
    }
}
