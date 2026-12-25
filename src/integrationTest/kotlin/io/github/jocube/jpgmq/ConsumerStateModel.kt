package io.github.jocube.jpgmq

import io.github.jocube.jpgmq.WriteOutcome.NOT_COMMITTED

// The fixture has one partition per topic, four separately appended records,
// a one-row fetch window and a fixed head. Thus we can predict each delivery
// without modelling buffers, JDBC requests, membership SQL or worker timing.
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
    val ready get() = owned && observed && eligible && position == HEAD && saved >= lastDelivery
    var lastDelivery = 0L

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
)

internal enum class Save { PLAIN, EFFECTS, THROW }
internal enum class Seek { OFFSET, BEGIN, END, CLEAR, THROW }

internal class ConsumerStateModel(val parts: List<History>) {
    private val current = mutableSetOf<Ticket>()
    private var unsafe = false
    private var turn = 0
    var effects = 0
    val owners get() = parts.filter { it.owned }

    fun reset() {
        retire()
        for (h in owners) {
            h.position = h.saved
            h.lastDelivery = h.saved
            h.observed = false
        }
    }

    private fun retire() {
        current.clear()
        if (owners.any { it.lastDelivery > it.saved }) unsafe = true
    }

    fun allowBareCommit() { unsafe = false }

    fun delivery(frozen: History? = null, skip: History? = null): Ticket {
        unsafe = false
        owners.forEach { it.observed = it != frozen }
        val next = (parts.drop(turn) + parts.take(turn)).firstOrNull {
            it.owned && it != frozen && !it.paused && it.position < HEAD && it != skip
        }
        val record = next?.let {
            turn = parts.indexOf(it) + 1
            it.accounted.add(it.position)
            it.lastDelivery = it.position + 1
            it to it.position++
        }
        if (skip != null) skip.position = HEAD
        return Ticket(ends(), record, skip).also { current.add(it) }
    }

    private fun ends() = owners.filter { it.position > it.saved }.associateWith { it.position }

    fun save(ticket: Ticket?, how: Save): Any {
        if (how == Save.PLAIN && ticket?.ends?.isEmpty() == true) return Unit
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
        if (owners.any { it !in selected && it.position > it.saved }) reset() else retire()
        for (h in selected) {
            h.position = when (how) {
                Seek.OFFSET -> offset
                Seek.END -> HEAD
                else -> h.beginning
            }
            h.authorize(h.position)
            h.saved = h.position
            h.lastDelivery = h.position
            h.observed = false
            val restart = how == Seek.BEGIN || how == Seek.CLEAR
            h.eligible = h.p.topic.compacted && restart
            if (restart) h.restarts++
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
