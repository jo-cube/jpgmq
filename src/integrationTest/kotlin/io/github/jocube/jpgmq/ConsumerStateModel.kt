package io.github.jocube.jpgmq

import io.github.jocube.jpgmq.WriteOutcome.NOT_COMMITTED

// The fixture has one partition per topic, four separately appended records
// and a fixed head. In buffered mode a single fetch loads through the head;
// otherwise a one-row window loads one record per poll.
internal const val HEAD = 4L

internal class History(val p: TopicPartition) {
    var position = 0L
    var saved = 0L
    var generation = 1L
    var restarts = 0L
    var eligible = p.topic.compacted
    var observed = false
    var paused = false
    var owned = true
    var beginning = 0L
    var gapUntil: Long? = null
    val hasGap get() = gapUntil != null
    var lastDelivery = 0L
    var fetched = 0L

    // Independent of the predicted commit target. A rewind requires proof
    // again. Only a seek or a reported gap can excuse missing deliveries.
    val accounted = mutableSetOf<Long>()
    val reported = mutableSetOf<Long>()
    fun authorize(target: Long) {
        accounted.removeIf { it >= target }
        accounted.addAll(0L until minOf(target, HEAD))
    }
}

internal class Ticket(
    val ends: Map<History, Long>,
    val record: Pair<History, Long>?,
    val skip: History? = null,
) {
    val advances: Boolean get() = record != null || skip != null
}

internal enum class Save { PLAIN, EFFECTS, THROW }
internal enum class Seek { OFFSET, BEGIN, END, CLEAR, THROW }

internal class ConsumerStateModel(val parts: List<History>, private val buffered: Boolean = false) {
    private val chunks: List<List<History>> = parts.groupBy { it.p.topic }.values.chunked(TOPICS_PER_READ) { it.flatten() }
    private val first = IntArray(chunks.size)
    private var chunkTurn = 0
    private val current = mutableSetOf<Ticket>()
    private val queue = ArrayDeque<History>()
    private val held = mutableSetOf<History>()
    private var unsafe = false
    var stagedGap: History? = null
    var effects = 0
    val owners get() = parts.filter { it.owned }
    val hasBuffered get() = queue.isNotEmpty()

    fun ready(h: History): Boolean =
        stagedGap == null && h.owned && h.observed && h.eligible && !h.hasGap && h.position == HEAD && h.saved >= h.lastDelivery

    private fun chunkOf(h: History): Int = chunks.indexOfFirst { h in it }

    fun pause(h: History, paused: Boolean, deferred: Boolean = false) {
        h.paused = paused
        if (paused && !deferred && stagedGap == h) stagedGap = null
        if (!buffered) return
        if (paused) {
            if (queue.remove(h)) held.add(h)
        } else {
            if (held.remove(h)) queue.addLast(h)
        }
    }

    fun reset() {
        retire()
        stagedGap = null
        queue.clear()
        held.clear()
        for (h in owners) {
            h.position = h.saved
            h.lastDelivery = h.saved
            h.fetched = h.saved
            h.observed = false
        }
    }

    private fun retire() {
        current.clear()
        if (owners.any { it.lastDelivery > it.saved }) unsafe = true
    }

    fun allowBareCommit() { unsafe = false }

    /** Account for a background fetch that completed and rotated chunks before a later reset discarded its page. */
    fun advanceChunk() {
        val ci = nextChunk(null) ?: return
        chunkTurn = (ci + 1) % chunks.size
    }

    fun reacquire(h: History) {
        reset()
        h.generation++
        // The returning partition is absent when choosing a group to read.
        // The read itself sees the new generation and can deliver from it.
        chunkTurn = nextChunk(h) ?: chunkTurn
    }

    private fun nextChunk(frozen: History?): Int? {
        if (chunks.size == 1) return 0
        for (i in chunks.indices) {
            val idx = (chunkTurn + i) % chunks.size
            if (chunks[idx].any { it.owned && it != frozen && !it.paused && (it.fetched < HEAD || it.hasGap) }) return idx
        }
        return null
    }

    fun delivery(frozen: History? = null, skip: History? = null): Ticket {
        unsafe = false
        stagedGap = null
        if (frozen != null) {
            queue.remove(frozen)
            held.remove(frozen)
            frozen.fetched = frozen.position
            frozen.observed = false
        }
        val record = if (!buffered) {
            owners.forEach { it.observed = it != frozen }
            val ci = nextChunk(frozen)
            if (ci != null) {
                val chunk = chunks[ci]
                chunkTurn = (ci + 1) % chunks.size
                val start = first[ci] % chunk.size
                val next = (chunk.drop(start) + chunk.take(start)).firstOrNull {
                    it.owned && it != frozen && !it.paused && !it.hasGap && it.position < HEAD && it != skip
                }
                next?.let {
                    first[ci] = chunk.indexOf(it) + 1
                    it.accounted.add(it.position)
                    it.lastDelivery = it.position + 1
                    it.fetched = it.position + 1
                    it to it.position++
                }
            } else null
        } else {
            if (queue.isEmpty()) {
                owners.forEach { it.observed = it != frozen }
                val ci = nextChunk(frozen)
                if (ci != null) {
                    val chunk = chunks[ci]
                    chunkTurn = (ci + 1) % chunks.size
                    val start = first[ci] % chunk.size
                    for (h in chunk.drop(start) + chunk.take(start)) {
                        if (h.owned && h != frozen && !h.paused && !h.hasGap && h.position < HEAD && h != skip) {
                            h.fetched = HEAD
                            queue.addLast(h)
                        }
                    }
                }
            }
            if (queue.isNotEmpty()) {
                val h = queue.removeFirst()
                val ci = chunkOf(h)
                first[ci] = chunks[ci].indexOf(h) + 1
                h.accounted.add(h.position)
                h.lastDelivery = h.position + 1
                val offset = h.position++
                if (h.position < h.fetched) queue.addLast(h)
                h to offset
            } else null
        }
        if (skip != null) {
            skip.position = HEAD
            skip.fetched = HEAD
        }
        return Ticket(ends(), record, skip).also { current.add(it) }
    }

    /** Record an observed delivery during gap exploration without predicting chunk rotation. */
    fun observeDelivery(record: Pair<History, Long>?, skips: List<History> = emptyList()): Ticket {
        unsafe = false
        stagedGap = null
        owners.forEach { it.observed = true }
        if (record != null) {
            val (h, offset) = record
            check(!h.hasGap) { "Delivered from gapped partition ${h.p}" }
            check(offset == h.position) { "Expected offset ${h.position} on ${h.p}, got $offset" }
            h.accounted.add(offset)
            h.position = offset + 1
            h.lastDelivery = h.position
            h.fetched = maxOf(h.fetched, h.position)
            val ci = chunkOf(h)
            first[ci] = chunks[ci].indexOf(h) + 1
            if (buffered) {
                queue.remove(h)
                if (h.position < HEAD) queue.addLast(h)
            }
        }
        for (skip in skips) {
            check(!skip.hasGap) { "Skipped gapped partition ${skip.p}" }
            skip.position = HEAD
            skip.fetched = HEAD
            skip.accounted.addAll(0L until HEAD)
        }
        return Ticket(ends(), record, skips.singleOrNull()).also { current.add(it) }
    }

    private fun ends() = owners.filter { it.position > it.saved }.associateWith { it.position }

    fun save(ticket: Ticket?, how: Save): Any {
        if (how == Save.PLAIN && ticket?.ends?.isEmpty() == true) return Unit
        if (how != Save.PLAIN && ticket?.advances == false) return Unit
        if (unsafe || ticket != null && ticket !in current) return reject()
        if (how == Save.PLAIN) {
            for ((h, end) in ticket?.ends ?: ends()) if (h.owned) h.saved = maxOf(h.saved, end)
        } else {
            requireNotNull(ticket)
            val (h, start) = ticket.record ?: ticket.skip?.let { it to it.lastDelivery } ?: return reject()
            val end = ticket.ends.getValue(h)
            if (!h.owned || h.saved !in start until end) return reject()
            if (how == Save.THROW) return rollback()
            h.saved = end
            effects++
        }
        return Unit
    }

    fun seek(selected: List<History>, how: Seek, offset: Long): Any {
        if (how == Seek.THROW) return rollback()
        if (how == Seek.CLEAR) effects++
        stagedGap = null
        if (owners.any { it !in selected && it.lastDelivery > it.saved }) reset() else {
            retire()
            queue.removeAll(selected)
            held.removeAll(selected)
        }
        for (h in selected) {
            h.generation++
            h.position = when (how) {
                Seek.OFFSET -> offset
                Seek.END -> HEAD
                else -> h.beginning
            }
            h.authorize(h.position)
            h.saved = h.position
            h.lastDelivery = h.position
            h.fetched = h.position
            h.observed = false
            val restart = how == Seek.BEGIN || how == Seek.CLEAR
            h.eligible = h.p.topic.compacted && restart
            if (restart) h.restarts++
            val resolved = if (h.p.topic.compacted) restart || h.position >= (h.gapUntil ?: 0L)
            else h.position >= (h.gapUntil ?: 0L)
            if (resolved) h.gapUntil = null
        }
        return Unit
    }

    private fun reject(): WriteOutcome {
        reset()
        return NOT_COMMITTED
    }

    private fun rollback(): Throwable {
        reset()
        return rollbackError
    }

    val rollbackError = IllegalStateException("roll back the effect")
}
