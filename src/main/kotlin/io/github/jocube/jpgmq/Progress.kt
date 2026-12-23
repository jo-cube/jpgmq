package io.github.jocube.jpgmq

// A worker left behind by a timed-out poll may already be changing the
// cursors. Only publish these values at an exclusive application handoff.
internal class Progress {
    var position = 0L
        private set
    var saved = 0L
        private set
    var lag = 0L
        private set

    fun publish(cursor: Cursor) {
        position = cursor.delivered
        saved = cursor.saved
        lag = cursor.head - position
    }
}

internal class Pauses(private val limit: Int) {
    val partitions = mutableSetOf<TopicPartition>()
    val checking = mutableSetOf<TopicPartition>()
    private class Held(val records: ArrayDeque<ConsumerRecord>, val charge: Long)
    private val held = mutableMapOf<TopicPartition, Held>()
    private var bytes = 0L

    fun pause(p: TopicPartition, cursor: Cursor, buffered: ArrayDeque<ArrayDeque<ConsumerRecord>>) {
        if (!partitions.add(p)) return
        checking.remove(p)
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
        if (p.topic.compacted) checking.add(p)
    }

    fun remove(p: TopicPartition) {
        partitions.remove(p)
        discard(p)
    }

    fun discard(p: TopicPartition) {
        checking.remove(p)
        bytes -= held.remove(p)?.charge ?: 0L
    }

    fun clearBuffers() {
        checking.clear()
        held.clear()
        bytes = 0
    }

    fun clear() {
        partitions.clear()
        clearBuffers()
    }
}
