package io.github.jocube.jpgmq

// A worker left behind by a timed-out poll may already be changing the
// cursors. Only publish these values at an exclusive application handoff.
internal class Progress {
    lateinit var owner: Cursor
        private set
    var position = 0L
        private set
    var saved = 0L
        private set
    var lag = 0L
        private set

    fun publish(cursor: Cursor) {
        owner = cursor
        position = cursor.delivered
        saved = cursor.saved
        lag = cursor.head - position
    }
}

// Caller-visible snapshot published only at serial handoffs. During an abandoned
// read the caller may coalesce pause changes here until the worker applies them.
internal class ConsumerView(private val compacted: Boolean) {
    private var assigned = emptySet<TopicPartition>()
    private var progress = emptyMap<TopicPartition, Progress>()
    private var paused = emptySet<TopicPartition>()
    private var ready = emptySet<TopicPartition>()
    private var compactCount = 0
    private var deferred = false

    val hasDeferredPauses: Boolean get() = deferred

    fun assignment(): Set<TopicPartition> = assigned
    fun paused(): Set<TopicPartition> = paused
    fun progress(p: TopicPartition): Progress = requireNotNull(progress[p]) { "$p is not assigned to this consumer." }

    fun caughtUp(partition: TopicPartition?): Boolean {
        check(compacted) { "isCaughtUp requires a COMPACT or COMPACT_DELETE topic." }
        return if (partition == null) compactCount != 0 && ready.size == compactCount else partition in ready
    }

    fun publish(
        positions: Map<TopicPartition, Cursor>,
        pausedPartitions: Set<TopicPartition>,
        readySuppressed: Boolean,
    ) {
        if (assigned != positions.keys) {
            assigned = java.util.Set.copyOf(positions.keys)
            compactCount = assigned.count { it.topic.compacted }
            progress = positions.mapValues { Progress() }
        }
        for ((p, cursor) in positions) progress.getValue(p).publish(cursor)
        if (paused != pausedPartitions) paused = java.util.Set.copyOf(pausedPartitions)
        if (compacted) ready = if (readySuppressed) emptySet() else buildSet {
            for ((p, cursor) in positions) {
                val target = cursor.target ?: continue
                if (cursor.saved >= cursor.lastRecordEnd && cursor.delivered >= target && cursor.delivered >= cursor.folded) add(p)
            }
        }
    }

    fun deferPause(selected: Collection<TopicPartition>, pause: Boolean) {
        paused = java.util.Set.copyOf(if (pause) paused + selected else paused - selected.toSet())
        deferred = true
    }

    fun applyDeferredPauses(
        positions: Map<TopicPartition, Cursor>,
        pausedPartitions: Set<TopicPartition>,
        apply: (TopicPartition, Boolean) -> Unit,
    ) {
        if (!deferred) return
        deferred = false
        for ((p, previous) in progress) {
            if (positions[p] === previous.owner && (p in paused) != (p in pausedPartitions)) {
                apply(p, p in paused)
            }
        }
        paused = java.util.Set.copyOf(pausedPartitions)
    }
}

internal class Pauses(private val limit: Int) {
    val partitions = mutableSetOf<TopicPartition>()
    private class Held(val records: ArrayDeque<ConsumerRecord>, val charge: Long)
    private val held = mutableMapOf<TopicPartition, Held>()
    private var bytes = 0L

    fun pause(p: TopicPartition, cursor: Cursor, buffered: ArrayDeque<ArrayDeque<ConsumerRecord>>) {
        if (!partitions.add(p)) return
        val records = buffered.firstOrNull { it.first().topicPartition == p } ?: return
        buffered.remove(records)
        var charge = 0L
        var keep = 0
        for (record in records) {
            val headers = record.headers.sumOf { 20L + 6L * it.name.length + 6L * it.value.size }
            val size = maxOf(64L, headers + (record.key?.size ?: 0) + (record.value?.size ?: 0))
            if (bytes + charge + size > limit) break
            charge += size
            keep++
        }
        if (keep == 0) {
            cursor.fetched = cursor.delivered
            cursor.skipTo = 0
            return
        }
        // The fetch window admits one last row over budget. Keep the
        // proven prefix so toggling pause never rereads that whole window.
        if (keep < records.size) {
            while (records.size > keep) records.removeLast()
            cursor.fetched = records.last().offset + 1
        }
        held[p] = Held(records, charge)
        bytes += charge
    }

    fun resume(p: TopicPartition, buffered: ArrayDeque<ArrayDeque<ConsumerRecord>>) {
        if (!partitions.remove(p)) return
        val page = held[p] ?: return
        discard(p)
        buffered.addLast(page.records)
    }

    fun remove(p: TopicPartition) {
        partitions.remove(p)
        discard(p)
    }

    fun discard(p: TopicPartition) {
        bytes -= held.remove(p)?.charge ?: 0L
    }

    fun clearBuffers() {
        held.clear()
        bytes = 0
    }

    fun clear() {
        partitions.clear()
        clearBuffers()
    }
}
