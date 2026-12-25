package io.github.jocube.jpgmq

import java.sql.SQLException
import javax.sql.DataSource

internal class Delivery(val cursor: Cursor, val end: Long)

/** Read-only poll result in delivery order. Keep the original batch as the acknowledgement token for its consumer. */
public class ConsumerBatch internal constructor(
    private val records: List<ConsumerRecord>,
    internal val epoch: Any,
    internal val ends: Map<TopicPartition, Delivery>,
    internal val starts: Map<TopicPartition, Long> = emptyMap(),
) : AbstractList<ConsumerRecord>(), RandomAccess {
    override val size: Int get() = records.size
    override fun get(index: Int): ConsumerRecord = records[index]
}

internal enum class PageStatus {
    NONE,
    UNCHECKED,
    CHECKED,
}

internal class PollState {
    var page: PageStatus = PageStatus.NONE
        private set
    var buffered: ArrayDeque<ArrayDeque<ConsumerRecord>> = ArrayDeque()
        private set
    var readFailure: SQLException? = null
    var pending: Change? = null
    var releasing: Map<TopicPartition, Long> = emptyMap()
    @Volatile var recheck: Boolean = false
    var checkedAt: Long = 0L

    val hasRecords: Boolean get() = buffered.isNotEmpty()
    val canDrainLocally: Boolean get() = page == PageStatus.CHECKED && !recheck && releasing.isEmpty()
    val suppressesReadiness: Boolean get() = pending != null || readFailure != null

    fun beginFetch() {
        // A failed recheck must not make an old suffix locally deliverable.
        page = PageStatus.UNCHECKED
        recheck = false
        checkedAt = System.nanoTime()
    }

    fun acceptFetched(
        records: ArrayDeque<ArrayDeque<ConsumerRecord>>?,
        drop: Set<TopicPartition>,
        expired: ExpiredMessagesException?,
    ) {
        if (records != null) {
            buffered = records
            if (drop.isNotEmpty()) buffered.removeAll { it.first().topicPartition in drop }
        }
        page = if (buffered.isEmpty()) PageStatus.NONE else PageStatus.UNCHECKED
        if (page == PageStatus.NONE && expired != null) readFailure = expired
    }

    fun markDelivered() {
        page = if (buffered.isEmpty()) PageStatus.NONE else PageStatus.CHECKED
    }

    fun clearAll() {
        readFailure = null
        buffered.clear()
        page = PageStatus.NONE
    }

    fun clearFor(partitions: Set<TopicPartition>, clearFailure: Boolean = false) {
        if (clearFailure) readFailure = null
        buffered.removeAll { it.first().topicPartition in partitions }
        if (buffered.isEmpty() && page == PageStatus.CHECKED) page = PageStatus.NONE
    }

    fun clearExpiredFor(p: TopicPartition) {
        if ((readFailure as? ExpiredMessagesException)?.topicPartition == p) readFailure = null
    }

    fun consumeFailure(): SQLException? {
        val error = readFailure ?: return null
        if (error is DataLossException) readFailure = null
        return error
    }

    fun pause(p: TopicPartition, cursor: Cursor, pauses: Pauses) {
        pauses.pause(p, cursor, buffered)
        clearExpiredFor(p)
        if (buffered.isEmpty() && page == PageStatus.CHECKED) page = PageStatus.NONE
    }

    fun resume(p: TopicPartition, pauses: Pauses) {
        val wasEmpty = buffered.isEmpty()
        pauses.resume(p, buffered)
        if (wasEmpty && buffered.isNotEmpty() && page == PageStatus.NONE) page = PageStatus.CHECKED
    }
}

internal sealed interface MembershipState {
    data object NeverJoined : MembershipState
    class Joined(val member: Member) : MembershipState
    class Left(val previous: Member) : MembershipState
}

internal class DeliveryRun {
    var token: Any = Any()
        private set
    var bareCommitAllowed: Boolean = true
        private set

    fun isCurrent(batch: ConsumerBatch): Boolean = batch.epoch === token

    fun allowBareCommit() {
        bareCommitAllowed = true
    }

    // Retire every issued batch token. Discarding unsaved records also forbids a bare commit() until a new delivery.
    fun retire(discardedUnsaved: Boolean) {
        token = Any()
        if (discardedUnsaved) bareCommitAllowed = false
    }
}

// Only the serial database worker mutates this state, except for the handoff to
// the waiting thread, after fetch completed and before it admits any more work.
internal class Consumption(
    source: DataSource,
    private val config: ConsumerConfig,
    topics: List<Topic>,
    listener: ConsumerRebalanceListener? = null,
    private val telemetry: Telemetry? = null,
    private val clock: () -> Long = System::nanoTime,
) {
    init { telemetry?.subscribed(topics, config.maxPollInterval.toNanos(), clock) }

    val notices = listener?.let(::Notifications)
    private val compacted = topics.any { it.compacted }
    private val group = Membership(source, config, topics)
    private val chunks = topics.chunked(TOPICS_PER_READ).let { groups -> groups.map { ReadGroup(it, groups.size == 1, compacted) } }
    private val byTopic = buildMap { for (chunk in chunks) for (topic in chunk.topics) put(topic, chunk) }
    private val heads = if (chunks.size > 1) ReadGroup(emptyList(), false) else null
    private var turn = 0
    private val source = TimedSource(source, config.requestTimeout)
    @Volatile private var membership: MembershipState = MembershipState.NeverJoined
    @Volatile private var lastPoll = System.nanoTime()
    private val run = DeliveryRun()

    private val currentMember: Member? get() = (membership as? MembershipState.Joined)?.member
    private val positions = mutableMapOf<TopicPartition, Cursor>()
    private val pauses = Pauses(config.fetchMaxBytes)
    private var rowCharge = (64 * topics.first().rowLimit).takeIf { it <= config.fetchMaxBytes } ?: 64
    private val poll = PollState()
    private val deadlines = mutableMapOf<TopicPartition, Long>()

    // Stop delivery at observation, even with a partly drained local page.
    // A withdrawn announcement resumes from the delivered boundary.
    private fun observe(announced: Set<TopicPartition>) {
        if (announced.isEmpty() && deadlines.isEmpty()) return
        // With a listener even a withdrawal must pass through release and
        // reassignment. The application may already have discarded its map.
        if (notices == null) deadlines.keys.retainAll(announced)
        for (p in announced) {
            val cursor = positions[p] ?: continue
            deadlines.putIfAbsent(p, clock() + config.maxPollInterval.toNanos())
            pauses.discard(p)
            if (notices != null) cursor.suppressed = true
            cursor.skipTo = 0
            cursor.fetched = cursor.delivered
            cursor.target = null
            poll.clearExpiredFor(p)
        }
        poll.clearFor(announced)
    }

    fun notice(closing: Boolean = false): Notice? {
        val events = notices ?: return null
        return when {
            events.lost.isNotEmpty() -> Notice.LOST
            giving(closing).any { it !in events.revoked } -> Notice.REVOKED
            !closing && events.fresh.isNotEmpty() -> Notice.ASSIGNED
            else -> null
        }
    }

    private fun giving(closing: Boolean) = if (closing) positions.keys else deadlines.keys

    fun notify(which: Notice, closing: Boolean) {
        snapshot()
        poll.recheck = true
        checkNotNull(notices).notify(which, giving(closing))
    }

    private fun forget(p: TopicPartition, involuntary: Boolean) {
        notices?.forget(p, involuntary)
        pauses.remove(p)
        positions.remove(p)
        deadlines.remove(p)
    }

    // Notification is final even on failure. Open deliveries still
    // prevent release until acknowledged or the original deadline.
    private fun giveUp() {
        if (deadlines.isEmpty() || poll.releasing.isNotEmpty()) return
        val now = clock()
        val ready = deadlines.filter { (p, end) ->
            val cursor = positions.getValue(p)
            now - end >= 0 || (notices == null || p in notices.revoked) && cursor.lastRecordEnd <= cursor.saved
        }
        if (ready.isEmpty()) return
        poll.releasing = ready.mapValues { positions.getValue(it.key).generation }
        if (ready.keys.any { positions.getValue(it).let { c -> c.lastRecordEnd > c.saved } }) retireRun()
        for (p in ready.keys) {
            forget(p, notices != null && p !in notices.revoked)
        }
        try { finishRelease() } catch (_: Exception) {
            // The next poll retries releasing before reading or draining.
        }
    }

    private fun finishRelease() {
        if (poll.releasing.isEmpty()) return
        group.release(checkNotNull(currentMember), poll.releasing)
        poll.releasing = emptyMap()
    }

    // Every token retirement goes through this transition:
    // - full reset (scope == null): rewind every cursor and drop all buffered/held pages and staged errors;
    // - clean seek (scope != null): replace sought cursors and drop their pages and staged errors, keeping proven suffixes elsewhere.
    private fun retireRun(
        scope: Set<TopicPartition>? = null,
        discardedUnsaved: Boolean = positions.values.any { it.lastRecordEnd > it.saved },
    ) {
        run.retire(discardedUnsaved)
        if (scope == null) {
            poll.clearAll()
            pauses.clearBuffers()
            for (cursor in positions.values) {
                cursor.lastRecordEnd = cursor.saved
                cursor.delivered = cursor.saved
                cursor.fetched = cursor.saved
                cursor.skipTo = 0
                cursor.target = null
            }
        } else {
            poll.clearFor(scope, clearFailure = true)
            for (p in scope) {
                val cursor = positions.getValue(p)
                pauses.discard(p)
                positions[p] = Cursor(cursor.generation, cursor.saved, restarts = cursor.restarts, head = cursor.head,
                    suppressed = cursor.suppressed)
            }
        }
    }

    private var assigned = emptySet<TopicPartition>()
    private var progress = emptyMap<TopicPartition, Progress>()
    private var paused = emptySet<TopicPartition>()
    private var ready = emptySet<TopicPartition>()
    private var compactCount = 0

    // Publish only at the application handoff. A timed-out read can still
    // be mutating positions while the caller inspects the previous result.
    fun snapshot() {
        if (assigned != positions.keys) {
            assigned = java.util.Set.copyOf(positions.keys)
            compactCount = assigned.count { it.topic.compacted }
            progress = positions.mapValues { Progress() }
        }
        for ((p, cursor) in positions) progress.getValue(p).publish(cursor)
        telemetry?.positions(positions)
        if (paused != pauses.partitions) paused = java.util.Set.copyOf(pauses.partitions)
        if (compacted) ready = if (poll.suppressesReadiness) emptySet() else buildSet {
            for ((p, cursor) in positions) {
                val target = cursor.target ?: continue
                if (cursor.saved >= cursor.lastRecordEnd && cursor.delivered >= target && cursor.delivered >= cursor.floor) add(p)
            }
        }
    }

    fun assignment(): Set<TopicPartition> = assigned
    fun paused(): Set<TopicPartition> = paused
    fun progress(p: TopicPartition): Progress = requireNotNull(progress[p]) { "$p is not assigned. Poll first." }

    // Only the caller updates this picture during an abandoned read.
    // Coalesce changes, then apply them on the next serial handoff.
    private var deferred = false

    fun deferPause(selected: Collection<TopicPartition>, pause: Boolean) {
        paused = java.util.Set.copyOf(if (pause) paused + selected else paused - selected.toSet())
        deferred = true
    }

    fun applyPauses() {
        if (!deferred) return
        deferred = false
        for ((p, previous) in progress) {
            if (positions[p] === previous.owner && (p in paused) != (p in pauses.partitions)) {
                pause(listOf(p), p in paused)
            }
        }
        paused = java.util.Set.copyOf(pauses.partitions)
    }

    fun pause(selected: Collection<TopicPartition>, pause: Boolean) {
        for (p in selected) {
            val cursor = positions[p] ?: continue
            if (pause) poll.pause(p, cursor, pauses) else poll.resume(p, pauses)
            cursor.suppressed = pause || notices != null && p in deadlines
        }
    }

    fun caughtUp(partition: TopicPartition?): Boolean {
        check(compacted) { "isCaughtUp requires a COMPACT or COMPACT_DELETE topic." }
        return if (partition == null) compactCount != 0 && ready.size == compactCount else partition in ready
    }

    @Volatile var stopping = false

    fun heartbeat() {
        val current = currentMember ?: return
        // Trigger an assignment read even if renewal blocks or fails.
        poll.recheck = true
        val deadline = lastPoll + config.maxPollInterval.toNanos()
        if (deadline - System.nanoTime() > 0) group.heartbeat(current, deadline) { stopping }
    }

    fun leave() {
        val current = currentMember ?: return
        retire(current)
        group.rebalance(current)
    }

    private fun retire(current: Member) {
        membership = MembershipState.Left(current)
        if (notices != null) for (p in positions.keys) notices.forget(p, true)
        pauses.clear()
        deadlines.clear()
        poll.releasing = emptyMap()
        retireRun()
        positions.clear()
    }

    // Called under the consumer lock, after any previous worker has finished.
    fun canDrain(): Boolean {
        if (!poll.canDrainLocally) return false
        if (notice() != null) return false
        if (deadlines.any { (p, end) -> clock() - end >= 0 || positions.getValue(p).let { it.lastRecordEnd <= it.saved } }) return false
        val now = System.nanoTime()
        if (now - poll.checkedAt >= config.heartbeatInterval) return false
        lastPoll = now
        telemetry?.polling()
        return true
    }

    private fun nextGroup(): ReadGroup {
        if (chunks.size == 1) return chunks.single()
        val busy = buildSet {
            for ((p, cursor) in positions) if (!cursor.suppressed && p !in deadlines && cursor.fetched != cursor.head) add(byTopic.getValue(p.topic))
        }
        for (i in chunks.indices) {
            val chunk = chunks[(turn + i) % chunks.size]
            if (chunk in busy) return chunk
        }
        return checkNotNull(heads)
    }

    private fun changed(p: TopicPartition, old: Cursor, page: Page?): Boolean {
        val seen = page?.positions?.get(p) ?: return true
        return old.generation != seen.generation || old.saved != seen.saved
    }

    // A queued read may have finished after its caller stopped waiting.
    // Check ownership without fetching, joining or extending the poll window.
    fun prepareClose() {
        val current = currentMember ?: return
        if (notices?.lost?.isEmpty() == true) run.allowBareCommit()
        val page = try {
            poll.pending?.let { resolve(it, null) }
            if (late()) null else source.borrow {
                readPage(it, current, config.groupId, positions, ReadGroup(emptyList(), false), 0, 0)
            }
        } catch (error: Throwable) {
            retireRun()
            for (p in positions.keys.toList()) forget(p, true)
            throw error
        }
        val gone = positions.filter { (p, old) -> changed(p, old, page) }
        if (gone.isNotEmpty()) {
            retireRun()
            for (p in gone.keys) forget(p, true)
        }
    }

    private fun late() = System.nanoTime() - lastPoll >= config.maxPollInterval.toNanos()

    fun fetch(continuation: Boolean = false) {
        if (!continuation && notices?.lost?.isEmpty() == true) run.allowBareCommit()
        poll.pending?.let { resolve(it, null) }
        finishRelease()
        if (notices != null && notices.lost.isNotEmpty()) return
        if (notices == null && deadlines.isNotEmpty()) {
            giveUp()
            finishRelease()
            if (canDrain()) return
        }
        if (currentMember != null && late()) {
            leave()
            if (notices != null) return
        }
        if (!continuation || currentMember == null) {
            lastPoll = System.nanoTime()
            telemetry?.polling()
        }
        var balanced = false
        repeat(7) {
            val current = when (val state = membership) {
                is MembershipState.Joined -> state.member
                is MembershipState.NeverJoined -> group.join(null).also { membership = MembershipState.Joined(it) }
                is MembershipState.Left -> group.join(state.previous).also { membership = MembershipState.Joined(it) }
            }
            // Estimate physical rows independently of the exact SQL byte window.
            val budget = config.fetchMaxBytes
            val limit = if (poll.hasRecords || poll.readFailure != null) 0 else
                minOf(16_384, 1 + (budget - 1) / rowCharge)
            poll.beginFetch()
            val chunk = when {
                limit == 0 && heads != null -> heads
                else -> nextGroup()
            }
            val page = source.readWithRetry(chunk) { c ->
                readPage(c, current, config.groupId, positions, chunk, limit, budget)
            }
            if (page == null) {
                // The next join can remove this incarnation and all stale
                // peers under one group lock, even if the group was lost.
                retire(current)
                if (notices != null) return
                return@repeat
            }
            if (page.rebalance && !balanced) {
                group.rebalance()
                balanced = true
                return@repeat
            }
            if (positions.any { (p, old) -> changed(p, old, page) }) {
                retireRun()
                val gone = positions.filter { (p, old) -> changed(p, old, page) }
                for (p in gone.keys) forget(p, true)
                if (notices != null) return
                return@repeat
            }
            updateCursors(page, chunk)
            observe(page.announced)
            page.loss?.let {
                retireRun()
                poll.readFailure = it
                giveUp()
                return
            }
            if (page.expired?.topicPartition?.topic?.compacted == true) {
                poll.readFailure = page.expired
                giveUp()
                return
            }
            if (chunk !== heads && limit > 0) turn = (chunks.indexOf(chunk) + 1) % chunks.size
            if (page.rows > 0) rowCharge = (page.charge / page.rows).toInt()
            poll.acceptFetched(
                records = if (page.rows > 0) page.records else null,
                drop = if (notices != null) deadlines.keys else emptySet(),
                expired = page.expired,
            )
            giveUp()
            if (chunk === heads && limit > 0 && poll.releasing.isEmpty() && nextGroup() !== heads) return@repeat
            return
        }
        error("Membership changed repeatedly. Retry poll and check the lease and pool timeouts.")
    }

    // This is still a private page. Delivery and acknowledgement move separate boundaries.
    private fun updateCursors(page: Page, chunk: ReadGroup) {
        for ((p, seen) in page.positions) {
            val cursor = positions.getOrPut(p) {
                notices?.fresh?.add(p)
                if (page.expired == null) seen else Cursor(seen.generation, seen.saved, restarts = seen.restarts)
            }
            cursor.head = seen.head
            if (p in page.announced || notices != null && p in deadlines) continue
            if (p.topic.compacted) {
                cursor.floor = seen.floor
                cursor.target = seen.target
                cursor.restarts = seen.restarts
            }
            if (cursor.fetched > seen.head) page.loss = DataLossException(config.groupId, p, cursor.fetched, seen.head)
            if (cursor.suppressed || chunk.index(p) == null) continue
            if (page.expired?.topicPartition?.topic?.compacted != true) cursor.fetched = seen.fetched
            if (p.topic.compacted) {
                // An abandoned empty read can advance fetched before
                // delivery. Its successor starts beyond the skipped tail.
                cursor.skipTo = maxOf(cursor.skipTo, seen.skipTo)
            }
        }
    }

    fun deliver(): ConsumerBatch {
        // A timed-out fetch can finish before a seek. Only hand off an error
        // that still belongs to this position, just like a staged record.
        poll.consumeFailure()?.let { throw it }
        val starts = if (compacted) mutableMapOf<TopicPartition, Long>() else null
        if (starts != null) {
            for ((p, cursor) in positions) {
                if (cursor.suppressed) continue
                if (cursor.skipTo > cursor.delivered) {
                    // A skip alone must not tie another partition's effects
                    // to this ownership. Still allow explicitly saving a
                    // wholly empty batch, as with a plain commit.
                    if (!poll.hasRecords) starts[p] = maxOf(cursor.saved, cursor.lastRecordEnd)
                    cursor.delivered = cursor.skipTo
                }
                cursor.skipTo = 0
            }
        }
        val records = buildList {
            while (size < config.maxPollRecords && poll.hasRecords) {
                val partition = poll.buffered.removeFirst()
                val p = partition.first().topicPartition
                val cursor = positions.getValue(p)
                starts?.putIfAbsent(p, maxOf(cursor.saved, cursor.lastRecordEnd))
                while (size < config.maxPollRecords && partition.isNotEmpty()) {
                    val record = partition.removeFirst()
                    add(record)
                    cursor.delivered = record.offset + 1
                }
                if (partition.isNotEmpty()) poll.buffered.addLast(partition)
                else cursor.delivered = cursor.fetched
                cursor.lastRecordEnd = cursor.delivered
                val chunk = byTopic.getValue(p.topic)
                chunk.first = checkNotNull(chunk.index(p)) + 1
            }
        }
        poll.markDelivered()
        run.allowBareCommit()
        // Bind to this ownership, not just the partition. An old acknowledged
        // token may outlive a handover, a successor's seek and a return.
        val ends = buildMap {
            for ((p, cursor) in positions) if (cursor.delivered > cursor.saved) put(p, Delivery(cursor, cursor.delivered))
        }
        return ConsumerBatch(records, run.token, ends, starts ?: emptyMap())
    }

    /** False if there was nothing to save. */
    fun commit(batch: ConsumerBatch?, operation: Telemetry.Settlement? = null): Boolean {
        if (batch != null && batch.ends.isEmpty()) return false
        if (!run.bareCommitAllowed || batch != null && !run.isCurrent(batch)) reject("Batch is no longer valid.")
        val moves = positions.mapNotNull { (p, cursor) ->
            val target = if (batch == null) cursor.delivered else
                batch.ends[p]?.takeIf { it.cursor === cursor }?.end ?: return@mapNotNull null
            if (target <= cursor.saved) null else Move(p, cursor.generation, cursor.saved, target)
        }
        if (moves.isNotEmpty()) operation?.start().during { save(Change(checkNotNull(currentMember), moves)) }
        return moves.isNotEmpty()
    }

    fun effects(batch: ConsumerBatch, action: (java.sql.Connection) -> Unit) {
        if (!run.isCurrent(batch) || batch.isEmpty() && batch.starts.isEmpty()) reject("Expected a current batch with progress.")
        val starts = if (compacted) batch.starts else buildMap {
            for (record in batch) putIfAbsent(record.topicPartition, record.offset)
        }
        val moves = starts.map { (p, start) ->
            val delivery = batch.ends.getValue(p)
            val cursor = delivery.cursor
            if (positions[p] !== cursor) reject("Ownership changed for $p.")
            val end = delivery.end
            // A previous empty batch may have been saved after this poll. No
            // other token can end strictly inside this batch's record range.
            if (cursor.saved !in start until end) reject("Commit effects for $p in order, exactly once per batch.")
            Move(p, cursor.generation, cursor.saved, end)
        }
        transaction(Change(checkNotNull(currentMember), moves), action)
    }

    private fun transaction(change: Change, action: (java.sql.Connection) -> Unit) {
        var committing = false
        try {
            source.transaction { c ->
                val transaction = change.begin(c) ?: reject("Stale batch for ${change.partitions()}. Poll again.")
                c.application(action)
                if (!change.apply(c, transaction)) reject("Transaction or assignment changed for ${change.partitions()}. Poll again.")
                committing = true
            }
        } catch (failure: Throwable) {
            if (committing) return resolve(change, failure)
            retireRun()
            throw failure
        }
        accepted(change)
    }

    fun seek(
        partitions: Collection<TopicPartition>,
        boundary: Boundary?,
        offset: Long? = null,
        action: ((java.sql.Connection) -> Unit)? = null,
    ) {
        check(poll.pending == null) { "Unresolved write. Poll before seeking." }
        val selected = partitions.toSet()
        require(selected.isNotEmpty()) { "Seek requires at least one partition." }
        require(offset == null || offset >= 0) { "Negative position." }
        val moves = selected.map { p ->
            val cursor = requireNotNull(positions[p]) { "$p is not assigned. Poll first." }
            Move(p, cursor.generation, cursor.saved, offset ?: cursor.saved, cursor.restarts)
        }
        val clean = positions.values.none { it.lastRecordEnd > it.saved }
        val change = Change(checkNotNull(currentMember), moves, seek = true, boundary = boundary)
        if (action == null) save(change) else transaction(change, action)
        // A seek retires every batch. Replay outstanding deliveries on
        // other partitions, otherwise keep their proven suffixes.
        if (positions.any { (key, other) -> key !in selected && other.lastRecordEnd > other.saved }) {
            retireRun()
        } else {
            retireRun(scope = selected, discardedUnsaved = !clean)
        }
    }

    private fun save(change: Change) {
        val accepted = try {
            source.borrow { change.apply(it) }
        } catch (rejected: CommitException) {
            retireRun()
            throw rejected
        } catch (error: Throwable) {
            resolve(change, error)
            return
        }
        if (!accepted) reject("Assignment changed for ${change.partitions()}. Poll again.")
        accepted(change)
    }

    private fun accepted(change: Change) {
        for (move in change.moves) {
            val cursor = positions.getValue(move.partition)
            cursor.saved = change.targets?.getValue(move.partition) ?: move.target
            if (change.boundary == Boundary.BEGINNING) cursor.restarts++
        }
        observe(change.announced)
    }

    private fun reject(reason: String): Nothing {
        retireRun()
        throw CommitException(WriteOutcome.NOT_COMMITTED, IllegalStateException(reason))
    }

    private fun resolve(change: Change, failure: Throwable?) {
        val saved = try {
            source.borrow { change.recover(it) }
        } catch (error: Throwable) {
            poll.pending = change
            retireRun()
            if (failure != null && failure !== error) error.addSuppressed(failure)
            throw CommitException(WriteOutcome.UNKNOWN, error)
        }
        poll.pending = null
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
            change.stored(it, seen)
        }
        if (failure == null || !stored || saved.size != change.moves.size) retireRun()
        if (failure != null && !stored) {
            val unchanged = retained.isNotEmpty() && retained.all { saved.getValue(it.partition).position == it.saved }
            throw CommitException(if (unchanged) WriteOutcome.NOT_COMMITTED else WriteOutcome.UNKNOWN, failure)
        }
    }
}
