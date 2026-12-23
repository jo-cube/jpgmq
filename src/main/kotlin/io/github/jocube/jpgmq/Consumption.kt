package io.github.jocube.jpgmq

import java.sql.SQLException
import javax.sql.DataSource

public class ConsumerBatch internal constructor(
    private val records: List<ConsumerRecord>,
    internal val epoch: Any,
    internal val ends: Map<Int, Long>,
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
        }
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
            val page = source.borrow { c -> readPage(c, current, config.groupId, positions, first, limit, budget) }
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
                cursor.fetched = seen.fetched
            }
            page.loss?.let {
                reset()
                readFailure = it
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
        val records = buildList {
            while (size < config.maxPollRecords && buffered.isNotEmpty()) {
                val partition = buffered.removeFirst()
                while (size < config.maxPollRecords && partition.isNotEmpty()) {
                    val record = partition.removeFirst()
                    add(record)
                    positions.getValue(record.partition).delivered = record.offset + 1
                    first = record.partition + 1
                }
                if (partition.isNotEmpty()) buffered.addLast(partition)
            }
        }
        staged = false
        val token = epoch ?: Any().also { epoch = it }
        return ConsumerBatch(records, token, positions.mapValues { it.value.delivered })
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
        if (batch.epoch !== epoch || batch.isEmpty()) reject("Expected a nonempty current batch.")
        val starts = linkedMapOf<Int, Long>()
        for (record in batch) starts.putIfAbsent(record.partition, record.offset)
        val moves = starts.map { (p, start) ->
            val cursor = positions.getValue(p)
            if (cursor.saved != start) reject("Commit effects in order, exactly once per batch.")
            Move(p, cursor.generation, start, batch.ends.getValue(p))
        }
        val change = Change(checkNotNull(member), moves)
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
        for (move in moves) positions.getValue(move.partition).saved = move.target
    }

    fun seek(p: Int, position: Long?, beginning: Boolean) {
        check(pending == null) { "Unresolved write. Poll before seeking." }
        val cursor = requireNotNull(positions[p]) { "Partition $p is not assigned. Poll first." }
        val current = checkNotNull(member)
        val target = position ?: source.borrow { boundary(it, current.topic, p, beginning) }
        require(target >= 0) { "Negative position." }
        val caughtUp = cursor.delivered == cursor.saved
        save(Change(current, listOf(Move(p, cursor.generation, cursor.saved, target))))
        if (caughtUp) cursor.delivered = target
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
        for (move in change.moves) positions.getValue(move.partition).saved = move.target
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
                cursor.saved = it
            }
        }
        val retained = change.moves.filter { it.partition in saved }
        val stored = retained.isNotEmpty() && retained.all { saved[it.partition] == it.target }
        if (failure == null || !stored || saved.size != change.moves.size) reset()
        if (failure != null && !stored) {
            val unchanged = retained.isNotEmpty() && retained.all { saved[it.partition] == it.saved }
            throw CommitException(if (unchanged) CommitOutcome.NOT_COMMITTED else CommitOutcome.UNKNOWN, failure)
        }
    }
}
