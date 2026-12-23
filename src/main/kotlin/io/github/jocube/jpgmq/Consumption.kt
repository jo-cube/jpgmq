package io.github.jocube.jpgmq

import java.sql.SQLException
import javax.sql.DataSource

public class ConsumerBatch internal constructor(
    private val records: List<ConsumerRecord>,
    internal val epoch: Any,
    internal val ends: Map<Int, Long>,
    internal val starts: Map<Int, Long> = emptyMap(),
) : AbstractList<ConsumerRecord>(), RandomAccess {
    override val size: Int get() = records.size
    override fun get(index: Int): ConsumerRecord = records[index]
}

// Only the serial database worker mutates this state, except for the handoff to
// the waiting thread, after fetch completed and before it admits any more work.
internal class Consumption(
    source: DataSource,
    private val config: ConsumerConfig,
    topic: Topic,
) {
    private val compacted = topic.compacted
    private val group = Membership(source, config, topic)
    private val source = TimedSource(source, config.requestTimeout)
    @Volatile private var member: Member? = null
    @Volatile private var lastPoll = System.nanoTime()
    private var epoch: Any? = Any()
    private val positions = mutableMapOf<Int, Cursor>()
    private var buffered = ArrayDeque<ArrayDeque<ConsumerRecord>>()
    private var rowCharge = if (config.fetchMaxBytes < 64 * topic.rowLimit) 64 else 64 * topic.rowLimit
    private var checkedAt = 0L
    @Volatile private var recheck = false
    private var staged = false
    private var first = 0
    private var readFailure: SQLException? = null
    private var pending: Change? = null

    private fun reset() {
        // Invalidate every token. Only dropped deliveries make a bare commit unsafe.
        epoch = if (epoch == null || positions.values.any { it.delivered > it.saved }) null else Any()
        readFailure = null
        buffered.clear()
        staged = false
        for (cursor in positions.values) {
            cursor.delivered = cursor.saved
            cursor.fetched = cursor.saved
            cursor.skipTo = 0
            cursor.target = null
        }
    }

    fun assignment(): Set<Int> = positions.keys.toSet()

    fun caughtUp(partition: Int?): Boolean {
        check(compacted) { "isCaughtUp requires a COMPACT or COMPACT_DELETE topic." }
        if (pending != null || readFailure != null || positions.isEmpty()) return false
        fun ready(cursor: Cursor): Boolean {
            val target = cursor.target ?: return false
            return cursor.saved == cursor.delivered && cursor.delivered >= target && cursor.delivered >= cursor.floor
        }
        return if (partition == null) positions.values.all(::ready) else positions[partition]?.let(::ready) == true
    }

    fun heartbeat() {
        val current = member ?: return
        // Trigger an assignment read even if renewal blocks or fails.
        recheck = true
        val deadline = lastPoll + config.maxPollInterval.toNanos()
        if (deadline - System.nanoTime() > 0) group.heartbeat(current, deadline)
    }

    fun leave() {
        val current = member ?: return
        member = null
        reset()
        positions.clear()
        group.rebalance(current)
    }

    // Called under the consumer lock, after any previous worker has finished.
    fun canDrain(): Boolean {
        if (staged || buffered.isEmpty() || recheck) return false
        val now = System.nanoTime()
        if (now - checkedAt >= config.heartbeatInterval) return false
        lastPoll = now
        return true
    }

    fun fetch() {
        pending?.let { resolve(it, null) }
        val now = System.nanoTime()
        if (now - lastPoll >= config.maxPollInterval.toNanos()) leave()
        lastPoll = now
        var balanced = false
        repeat(5) {
            val current = member ?: group.join().also { member = it }
            // Estimate physical rows independently of the exact SQL byte window.
            val budget = config.fetchMaxBytes
            val limit = if (buffered.isNotEmpty() || readFailure != null) 0 else
                minOf(16_384, 1 + (budget - 1) / rowCharge)
            // A failed recheck must not make an old suffix locally deliverable.
            staged = true
            recheck = false
            checkedAt = System.nanoTime()
            val page = source.readWithRetry(current) { c ->
                readPage(c, current, config.groupId, positions, first, limit, budget)
            }
            if (page == null) {
                leave()
                return@repeat
            }
            if (page.rebalance && !balanced) {
                group.rebalance()
                balanced = true
                return@repeat
            }
            if (positions.any { (p, old) ->
                    val seen = page.positions[p]
                    seen == null || old.generation != seen.generation || old.saved != seen.saved
                }) {
                reset()
                positions.clear()
                return@repeat
            }
            for ((p, seen) in page.positions) {
                val cursor = positions.getOrPut(p) { seen }
                if (!compacted || page.expired == null) cursor.fetched = seen.fetched
                if (compacted) {
                    cursor.floor = seen.floor
                    cursor.target = seen.target
                    // An abandoned empty read can advance fetched before
                    // delivery. Its successor starts beyond the skipped tail.
                    cursor.skipTo = maxOf(cursor.skipTo, seen.skipTo)
                }
            }
            page.loss?.let {
                reset()
                readFailure = it
                return
            }
            if (compacted && page.expired != null) {
                readFailure = page.expired
                return
            }
            if (page.rows > 0) {
                rowCharge = (page.charge / page.rows).toInt()
                buffered = page.records
            }
            staged = buffered.isNotEmpty()
            if (!staged && page.expired != null) readFailure = page.expired
            return
        }
        error("Membership changed repeatedly. Retry poll and check the lease and pool timeouts.")
    }

    fun deliver(): ConsumerBatch {
        // A timed-out fetch can finish before a seek. Only hand off an error
        // that still belongs to this position, just like a staged record.
        readFailure?.let {
            if (it is DataLossException) readFailure = null
            throw it
        }
        val starts = if (compacted) mutableMapOf<Int, Long>() else null
        if (starts != null) {
            for ((p, cursor) in positions) {
                if (cursor.skipTo > cursor.delivered) {
                    starts[p] = cursor.delivered
                    cursor.delivered = cursor.skipTo
                }
                cursor.skipTo = 0
            }
        }
        val records = buildList {
            while (size < config.maxPollRecords && buffered.isNotEmpty()) {
                val partition = buffered.removeFirst()
                val p = partition.first().partition
                val cursor = positions.getValue(p)
                starts?.putIfAbsent(p, cursor.delivered)
                while (size < config.maxPollRecords && partition.isNotEmpty()) {
                    val record = partition.removeFirst()
                    add(record)
                    cursor.delivered = record.offset + 1
                    first = record.partition + 1
                }
                if (partition.isNotEmpty()) buffered.addLast(partition)
                else cursor.delivered = cursor.fetched
            }
        }
        staged = false
        val token = epoch ?: Any().also { epoch = it }
        return ConsumerBatch(records, token, positions.mapValues { it.value.delivered }, starts ?: emptyMap())
    }

    fun commit(batch: ConsumerBatch?) {
        if (batch != null && batch.ends.isEmpty()) return
        if (epoch == null || batch != null && batch.epoch !== epoch) reject("Batch is no longer valid.")
        val moves = positions.mapNotNull { (p, cursor) ->
            val target = if (batch == null) cursor.delivered else batch.ends[p] ?: return@mapNotNull null
            if (target <= cursor.saved) null else Move(p, cursor.generation, cursor.saved, target)
        }
        if (moves.isNotEmpty()) save(Change(checkNotNull(member), moves))
    }

    fun effects(batch: ConsumerBatch, action: (java.sql.Connection) -> Unit) {
        if (batch.epoch !== epoch || batch.isEmpty() && batch.starts.isEmpty()) reject("Expected a current batch with progress.")
        val starts = if (compacted) batch.starts else buildMap {
            for (record in batch) putIfAbsent(record.partition, record.offset)
        }
        val moves = starts.map { (p, start) ->
            val cursor = positions.getValue(p)
            if (cursor.saved != start) reject("Commit effects in order, exactly once per batch.")
            Move(p, cursor.generation, start, batch.ends.getValue(p))
        }
        transaction(Change(checkNotNull(member), moves), action)
    }

    private fun transaction(change: Change, action: (java.sql.Connection) -> Unit) {
        var committing = false
        try {
            source.transaction { c ->
                val transaction = change.begin(c) ?: reject("Batch is stale. Poll again.")
                c.application(action)
                if (!change.apply(c, transaction)) reject("Transaction or assignment changed. Poll again.")
                committing = true
            }
        } catch (failure: Throwable) {
            if (committing) return resolve(change, failure)
            reset()
            throw failure
        }
        accepted(change)
    }

    fun seek(p: Int, position: Long?, beginning: Boolean, action: ((java.sql.Connection) -> Unit)? = null) {
        check(pending == null) { "Unresolved write. Poll before seeking." }
        val cursor = requireNotNull(positions[p]) { "Partition $p is not assigned. Poll first." }
        val current = checkNotNull(member)
        // A compacted restart samples D, F and N in the fenced update itself.
        val target = if (beginning && compacted) cursor.saved else
            position ?: source.borrow { boundary(it, current.topic, p, beginning) }
        require(target >= 0) { "Negative position." }
        val clean = cursor.delivered == cursor.saved
        val change = Change(current, listOf(Move(p, cursor.generation, cursor.saved, target)), seek = true,
            restartFrom = cursor.restarts.takeIf { beginning && (compacted || action != null) })
        if (action == null) save(change) else transaction(change, action)
        if (clean) cursor.delivered = cursor.saved
        reset()
    }

    private fun save(change: Change) {
        val accepted = try {
            source.borrow { change.apply(it) }
        } catch (rejected: CommitException) {
            reset()
            throw rejected
        } catch (error: Throwable) {
            resolve(change, error)
            return
        }
        if (!accepted) reject("Assignment changed. Poll again.")
        accepted(change)
    }

    private fun accepted(change: Change) {
        for (move in change.moves) {
            val cursor = positions.getValue(move.partition)
            cursor.saved = change.restartedAt ?: move.target
            change.restartFrom?.let { cursor.restarts = it + 1 }
        }
    }

    private fun reject(reason: String): Nothing {
        reset()
        throw CommitException(CommitOutcome.NOT_COMMITTED, IllegalStateException(reason))
    }

    private fun resolve(change: Change, failure: Throwable?) {
        val saved = try {
            source.borrow { change.recover(it) }
        } catch (error: Throwable) {
            pending = change
            reset()
            if (failure != null && failure !== error) error.addSuppressed(failure)
            throw CommitException(CommitOutcome.UNKNOWN, error)
        }
        pending = null
        for (move in change.moves) {
            val cursor = positions.getValue(move.partition)
            saved[move.partition]?.let {
                cursor.generation = move.generation + 1
                cursor.saved = it.position
                cursor.restarts = it.restarts
            }
        }
        val retained = change.moves.filter { it.partition in saved }
        val stored = retained.isNotEmpty() && retained.all {
            val seen = saved.getValue(it.partition)
            when {
                change.restarting -> seen.restarts == change.restartFrom!! + 1
                change.seek && compacted -> !seen.eligible && seen.position == it.target
                else -> seen.position == it.target
            }
        }
        if (failure == null || !stored || saved.size != change.moves.size) reset()
        if (failure != null && !stored) {
            val unchanged = retained.isNotEmpty() && retained.all { saved.getValue(it.partition).position == it.saved }
            throw CommitException(if (unchanged) CommitOutcome.NOT_COMMITTED else CommitOutcome.UNKNOWN, failure)
        }
    }
}
