package io.github.jocube.jpgmq

import java.sql.SQLException

/**
 * Notifications run on the [Consumer.poll] or [Consumer.close] thread. Errors propagate to that caller.
 * After a callback throws, only [onPartitionsAssigned] can repeat for the same assignment.
 */
public interface ConsumerRebalanceListener {
    /** Initialize local state before delivery. Seeking and pausing are allowed. */
    @Throws(SQLException::class)
    public fun onPartitionsAssigned(partitions: Collection<TopicPartition>): Unit = Unit

    /**
     * Finish work during handover. Unless you override [onPartitionsLost], this also runs after loss,
     * including a database restart. See [onPartitionsLost] before using positions or committing here.
     */
    @Throws(SQLException::class)
    public fun onPartitionsRevoked(partitions: Collection<TopicPartition>): Unit = Unit

    /**
     * Discard state for partitions already absent from [Consumer.assignment]. [Consumer.position] throws
     * for them and a commit can fail. The default calls [onPartitionsRevoked].
     */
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
    private val known = mutableSetOf<TopicPartition>()

    fun forget(p: TopicPartition, involuntary: Boolean) {
        if (known.remove(p) && involuntary && p !in revoked) lost.add(p)
        fresh.remove(p)
        revoked.remove(p)
    }

    fun notify(which: Notice, giving: Set<TopicPartition>) {
        when (which) {
            Notice.LOST -> {
                val partitions = java.util.Set.copyOf(lost)
                lost.clear()
                listener.onPartitionsLost(partitions)
            }
            Notice.REVOKED -> {
                val partitions = giving - revoked
                val told = java.util.Set.copyOf(partitions.filter { it in known })
                revoked.addAll(partitions)
                fresh.removeAll(partitions)
                if (told.isNotEmpty()) listener.onPartitionsRevoked(told)
            }
            Notice.ASSIGNED -> {
                known.addAll(fresh)
                listener.onPartitionsAssigned(java.util.Set.copyOf(fresh))
                fresh.clear()
            }
        }
    }
}
