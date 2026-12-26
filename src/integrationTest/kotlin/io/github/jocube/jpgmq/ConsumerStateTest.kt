package io.github.jocube.jpgmq

import io.github.jocube.jpgmq.WriteOutcome.NOT_COMMITTED
import io.github.jocube.jpgmq.WriteOutcome.UNKNOWN
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.time.Duration
import java.time.Duration.ZERO
import java.time.Instant
import java.util.concurrent.FutureTask
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.TimeoutException
import javax.sql.DataSource
import kotlin.random.Random

internal class ConsumerStateTest : StorageFixture() {
    companion object {
        @JvmStatic fun sequences(): List<Arguments> = buildList {
            for (seed in System.getProperty("consumerSeeds", "29,83").split(',')) {
                for (kind in listOf("time", "keys", "mixed", "wide")) {
                    for (listen in listOf(false, true)) {
                        for (buffered in listOf(false, true)) add(Arguments.of(seed.toLong(), kind, listen, buffered))
                    }
                }
            }
        }
    }

    private val clock = HandoverClock()
    private lateinit var config: ConsumerConfig
    private var buffered = false
    private lateinit var model: ConsumerStateModel
    private lateinit var reader: Consumer
    private lateinit var audit: Connection
    private lateinit var pool: DataSource
    private lateinit var input: Switch
    private lateinit var random: Random
    private val parts get() = model.parts
    private val all get() = parts.map { it.p }
    private val tokens = mutableListOf<Pair<Ticket, ConsumerBatch>>()
    private val trace = mutableListOf<String>()
    private val notices = mutableListOf<Pair<String, Set<TopicPartition>>>()
    private var listening = false
    private var subscribed = false
    private var joined = false
    private var closing = false
    private var closed = false
    private var pending: Pair<History, Long>? = null
    private var pauseOnAssign: Set<TopicPartition> = emptySet()
    private var effectCalls = 0

    private val listener = object : ConsumerRebalanceListener {
        override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
            assertTrue(reader.assignment().containsAll(partitions))
            assertThrows(IllegalStateException::class.java) { reader.poll(ZERO) }
            val toPause = partitions.filter { it in pauseOnAssign }
            if (toPause.isNotEmpty()) {
                reader.pause(toPause)
                for (p in toPause) model.pause(parts.single { it.p == p }, true)
            }
            notices.add("assigned" to partitions.toSet())
        }
        override fun onPartitionsLost(partitions: Collection<TopicPartition>) {
            assertTrue(reader.assignment().intersect(partitions.toSet()).isEmpty())
            notices.add("lost" to partitions.toSet())
        }
        override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
            assertTrue(reader.assignment().containsAll(partitions))
            notices.add("revoked" to partitions.toSet())
        }
    }

    @ParameterizedTest(name = "seed={0} {1} listener={2} buffered={3}")
    @MethodSource("sequences")
    fun sequence(seed: Long, kind: String, listen: Boolean, buffered: Boolean) {
        val label = "seed=$seed $kind listener=$listen buffered=$buffered"
        random = Random(seed xor kind.hashCode().toLong() xor (if (listen) 256L else 0L) xor if (buffered) 512L else 0L)
        listening = listen
        this.buffered = buffered
        config = ConsumerConfig("model") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
            automaticCleanup = false
            maxPollRecords = 1
            fetchMaxBytes = if (buffered) MIB else 1
        }
        val topics = buildList {
            when (kind) {
                "time" -> add(create(TopicConfig("orders", 1)))
                "keys" -> add(create(TopicConfig("prices", 2) {
                    cleanupPolicy = CleanupPolicy.COMPACT
                    deleteRetention = ZERO
                }))
                "mixed" -> {
                    add(create(TopicConfig("orders", 1)))
                    add(create(TopicConfig("prices", 1) {
                        cleanupPolicy = CleanupPolicy.COMPACT
                        deleteRetention = ZERO
                    }))
                }
                "wide" -> {
                    for (i in 0 until 4) add(create(TopicConfig("orders-$i", 1)))
                    add(create(TopicConfig("prices", 2) {
                        cleanupPolicy = CleanupPolicy.COMPACT
                        deleteRetention = ZERO
                    }))
                }
            }
        }
        model = ConsumerStateModel(
            topics.flatMap { t -> (0 until t.config.partitions).map { p -> History(TopicPartition(t, p)) } },
            buffered = buffered,
        )
        db.execute("CREATE TABLE effects(id int); UPDATE jpgmq.topics SET next_run='infinity'")
        oneSlot(source).use { loans ->
            pool = loans
            Publisher(pool, PublisherConfig { automaticCleanup = false }).use { writer ->
                for (t in topics) {
                    for (p in 0 until t.config.partitions) {
                        val key = if (t.compacted) {
                            generateSequence(0) { it + 1 }.map { byteArrayOf(it.toByte()) }
                                .first { (murmur2(it) and Int.MAX_VALUE) % t.config.partitions == p }
                        } else byteArrayOf(42)
                        for (i in 0L until HEAD) {
                            val value = if (t.compacted && i == HEAD - 1) null else byteArrayOf(i.toByte())
                            writer.publish(PublishRecord(t, key, value, partition = p.takeUnless { t.compacted }))
                        }
                    }
                }
            }
            input = Switch(pool)
            source.connection.use { observer ->
                audit = observer
                try {
                    Consumer(input, config).use {
                        reader = it
                        exercise(topics)
                    }
                } catch (failure: Throwable) {
                    throw AssertionError("$label after ${trace.size} steps\n${trace.joinToString("\n")}", failure)
                }
            }
        }
        println("$label steps=${trace.size}")
    }

    private fun exercise(topics: List<Topic>) {
        lookup()
        step("subscribe") {
            reader.subscribe(topics, listener.takeIf { listening })
            if (parts.size > 1) clock.install(reader)
            subscribed = true
            assertThrows(IllegalStateException::class.java) { reader.subscribe(topics) }
        }
        poll(timed = true)
        val scenarios = mutableListOf<() -> Unit>(
            ::commits, ::interruptions, ::lostReply, ::cancel, ::membership, ::badHead, ::takeover,
        )
        if (parts.size > 1) {
            scenarios.add(::handover)
            scenarios.add(::withdrawal)
        }
        for (scenario in scenarios.shuffled(random)) {
            repeat(12) { randomStep() }
            resumeAll()
            seek(Seek.BEGIN)
            scenario()
        }
        resumeAll()
        seek(Seek.BEGIN)
        gaps()
        shortClose()
    }

    private fun randomStep() {
        val h = parts.random(random)
        when (random.nextInt(16)) {
            in 0..5 -> poll()
            6 -> save()
            7, 8, 9 -> save(if (random.nextBoolean()) tokens.lastIndex else random.nextInt(tokens.size), Save.entries.random(random))
            10 -> pause(h, !h.paused)
            11 -> lookup()
            12 -> {
                step("wakeup") { reader.wakeup() }
                step("consume wake") { assertThrows(WakeupException::class.java) { reader.poll(ZERO) } }
            }
            else -> seek(Seek.entries.random(random), if (random.nextBoolean()) parts else listOf(h), random.nextLong(HEAD + 1))
        }
    }

    private fun step(name: String, action: () -> Unit) {
        trace.add("${trace.size + 1} $name")
        action()
        verify()
    }

    private fun verify() {
        if (closing || !subscribed) {
            val p = all.first()
            assertThrows(IllegalStateException::class.java) { reader.assignment() }
            assertThrows(IllegalStateException::class.java) { reader.paused() }
            assertThrows(IllegalStateException::class.java) { reader.position(p) }
            assertThrows(IllegalStateException::class.java) { reader.committed(p) }
            assertThrows(IllegalStateException::class.java) { reader.currentLag(p) }
            assertThrows(IllegalStateException::class.java) { reader.isCaughtUp() }
            assertThrows(IllegalStateException::class.java) { reader.isCaughtUp(p) }
            assertThrows(IllegalStateException::class.java) { reader.commit() }
        } else {
            val owners = if (joined) model.owners else emptyList()
            assertEquals(owners.map { it.p }.toSet(), reader.assignment())
            assertEquals(owners.filter { it.paused }.map { it.p }.toSet(), reader.paused())
            val keys = owners.filter { it.p.topic.compacted }
            for (h in parts) {
                val p = h.p
                if (h in owners) {
                    assertEquals(h.position, reader.position(p), "position $p")
                    assertEquals(h.saved, reader.committed(p), "committed $p")
                    assertEquals(HEAD - h.position, reader.currentLag(p), "lag $p")
                } else {
                    assertThrows(IllegalArgumentException::class.java) { reader.position(p) }
                    assertThrows(IllegalArgumentException::class.java) { reader.committed(p) }
                    assertThrows(IllegalArgumentException::class.java) { reader.currentLag(p) }
                }
                if (parts.any { it.p.topic.compacted }) assertEquals(h in owners && model.ready(h), reader.isCaughtUp(p), "ready $p")
                else assertThrows(IllegalStateException::class.java) { reader.isCaughtUp(p) }
            }
            if (parts.any { it.p.topic.compacted }) assertEquals(keys.isNotEmpty() && keys.all { model.ready(it) }, reader.isCaughtUp())
            else assertThrows(IllegalStateException::class.java) { reader.isCaughtUp() }
        }
        audit.createStatement().use { s ->
            s.executeQuery("""
                SELECT topic_id,partition_id,position,generation,coalesce(restarts,0),eligible,start_target,member_id
                FROM jpgmq.assignments ORDER BY topic_id,partition_id
            """).use { rows ->
                if (joined) for (h in parts) {
                    assertTrue(rows.next())
                    assertEquals(h.p.topic.id, rows.getLong(1))
                    assertEquals(h.p.partition, rows.getInt(2))
                    val stored = rows.getLong(3)
                    for (offset in 0L until minOf(HEAD, stored)) {
                        assertTrue(offset in h.accounted, "undelivered ${h.p} offset $offset behind $stored")
                    }
                    val expected = pending?.takeIf { it.first == h }?.second ?: h.saved
                    assertEquals(expected, stored, "row ${h.p}")
                    assertEquals(h.generation, rows.getLong(4), "generation ${h.p}")
                    assertEquals(h.restarts, rows.getLong(5))
                    assertEquals(h.eligible.takeIf { h.p.topic.compacted }, rows.getObject(6))
                    assertEquals(HEAD.takeIf { h.p.topic.compacted }, rows.getObject(7))
                    assertEquals(closed, rows.getObject(8) == null)
                }
                assertFalse(rows.next())
            }
            s.executeQuery("SELECT count(*) FROM effects").use { rows ->
                assertTrue(rows.next())
                assertEquals(model.effects, rows.getInt(1))
            }
        }
    }

    private fun poll(
        timed: Boolean = false,
        frozen: History? = null,
        skip: History? = null,
        events: List<Pair<String, Set<TopicPartition>>> = emptyList(),
    ) = step("poll ${if (timed) "timed" else "zero"} token=${tokens.size}") {
        val batch = reader.poll(if (timed) Duration.ofSeconds(5) else ZERO)
        val expected = if (joined) events else listOf("assigned" to all.toSet())
        joined = true
        val ticket = model.delivery(frozen, skip)
        assertEquals(listOfNotNull(ticket.record?.let { it.first.p to it.second }), batch.map { it.topicPartition to it.offset })
        assertEquals(if (listening) expected else emptyList(), notices)
        notices.clear()
        for (record in batch) {
            val value = if (record.topic.compacted && record.offset == HEAD - 1) null else record.offset.toByte()
            assertEquals(value, record.value?.single())
        }
        tokens.add(ticket to batch)
    }

    private fun lookup() = step("look up boundaries and times") {
        assertEquals(parts.associate { it.p to it.beginning }, reader.beginningOffsets(all))
        assertEquals(all.associateWith { HEAD }, reader.endOffsets(all))
        assertEquals(all.associateWith { 0L }, reader.offsetsForTimes(all.associateWith { Instant.EPOCH }).mapValues { it.value?.offset })
        assertEquals(all.associateWith { null }, reader.offsetsForTimes(all.associateWith { Instant.MAX }))
    }

    private fun pause(h: History, paused: Boolean, deferred: Boolean = false) = step("pause ${h.p}=$paused") {
        if (paused) reader.pause(listOf(h.p)) else reader.resume(listOf(h.p))
        model.pause(h, paused, deferred = deferred)
    }

    private fun drainBuffered() {
        while (model.hasBuffered) poll()
    }

    private fun resumeAll() = parts.filter { it.paused }.forEach { pause(it, false) }

    private fun effects(fail: Boolean) = ConsumerEffects { tx ->
        effectCalls++
        assertThrows(IllegalStateException::class.java) { reader.assignment() }
        tx.createStatement().use { it.execute("INSERT INTO effects VALUES (1)") }
        if (fail) throw model.rollbackError
    }

    private fun outcome(expected: Any, block: Boolean, action: () -> Unit) {
        val before = effectCalls
        val actual = try {
            action()
        } catch (error: CommitException) {
            error.outcome
        } catch (error: IllegalStateException) {
            error
        }
        assertEquals(expected, actual)
        assertEquals(before + if (block && expected != NOT_COMMITTED) 1 else 0, effectCalls)
    }

    private fun save(index: Int? = null, how: Save = Save.PLAIN) = step("commit $index $how") {
        val pair = index?.let { tokens[it] }
        outcome(model.save(pair?.first, how), how != Save.PLAIN && pair?.first?.advances == true) {
            if (pair == null) reader.commit()
            else if (how == Save.PLAIN) reader.commit(pair.second)
            else reader.commit(pair.second, effects(how == Save.THROW))
        }
    }

    private fun seek(how: Seek, selected: List<History> = parts, offset: Long = 0) {
        val single = selected.size == 1 || how == Seek.OFFSET
        val targets = if (single) selected.take(1) else selected
        val ps = targets.map { it.p }
        step("seek $how $ps $offset") {
            outcome(model.seek(targets, how, offset), how == Seek.CLEAR || how == Seek.THROW) {
                when (how) {
                    Seek.OFFSET -> reader.seek(ps.first(), offset)
                    Seek.END -> if (single) reader.seekToEnd(ps.first()) else reader.seekToEnd(ps)
                    Seek.BEGIN -> if (single) reader.seekToBeginning(ps.first()) else reader.seekToBeginning(ps)
                    Seek.CLEAR, Seek.THROW -> {
                        val block = effects(how == Seek.THROW)
                        if (single) reader.seekToBeginning(ps.first(), block) else reader.seekToBeginning(ps, block)
                    }
                }
            }
        }
    }

    private fun commits() {
        poll()
        val old = tokens.lastIndex
        poll()
        save(old, Save.EFFECTS)
        save(tokens.lastIndex, Save.THROW)
        save()
        poll()
        val retired = tokens.lastIndex
        seek(Seek.BEGIN)
        save(retired)
        save(retired, Save.EFFECTS)
        poll()
        poll()
        save(tokens.lastIndex - 1)
        save(tokens.lastIndex, Save.EFFECTS)
        seek(Seek.BEGIN)
        poll()
        poll()
        poll()
        save(tokens.lastIndex, Save.EFFECTS) // same partition as an unpaid predecessor
        seek(Seek.BEGIN)
        poll()
        for (h in parts) pause(h, true)
        poll()
        save(tokens.lastIndex) // a completed empty poll still covers that delivery
        save(tokens.lastIndex, Save.EFFECTS)
        resumeAll()
        seek(Seek.CLEAR)
        seek(Seek.THROW)
    }

    private fun interruptions() {
        poll()
        val earlier = tokens.lastIndex
        drainBuffered()
        val gate = FetchGate(pool)
        input.next = gate
        try {
            step("time out with SQL reply held") {
                val empty = reader.poll(Duration.ofNanos(1))
                gate.entered.pass()
                assertTrue(empty.isEmpty())
                tokens.add(Ticket(emptyMap(), null) to empty)
            }
            val h = parts.random(random)
            pause(h, true)
            pause(h, false)
        } finally { gate.proceed.countDown() }
        save(tokens.lastIndex)
        save(earlier)
        poll()
        for (wake in listOf(false, true).shuffled(random)) {
            drainBuffered()
            step(if (wake) "wake waiting poll" else "interrupt waiting poll") {
                waiting { thread, result ->
                    assertThrows(IllegalStateException::class.java) { reader.commit() }
                    if (wake) reader.wakeup() else thread.interrupt()
                    val error = result.get(5, SECONDS).exceptionOrNull()
                    if (wake) assertInstanceOf(WakeupException::class.java, error)
                    else assertInstanceOf(InterruptedException::class.java, error)
                }
            }
            poll()
        }
        save()
        // A failed fetch after discarding work can restore permission for
        // a local bare commit only on the listener path.
        seek(Seek.BEGIN)
        poll()
        seek(Seek.BEGIN)
        step("failed statement") {
            input.next = object : Intercept(pool) {
                override fun execute(connection: Connection, statement: PreparedStatement): ResultSet =
                    connection.createStatement().use { it.executeQuery("SELECT 1/0") }
            }
            assertEquals("22012", assertThrows(SQLException::class.java) { reader.poll(ZERO) }.sqlState)
            if (listening) model.allowBareCommit()
        }
        save()
    }

    private fun waiting(action: (Thread, FutureTask<Result<ConsumerBatch>>) -> Unit) {
        val gate = FetchGate(pool)
        input.next = gate
        val task = FutureTask { runCatching { reader.poll(ZERO) } }
        val caller = Thread.startVirtualThread(task)
        try {
            gate.entered.pass()
            action(caller, task)
        } finally {
            gate.proceed.countDown()
            task.get(5, SECONDS)
        }
    }

    private fun lostReply() {
        for (uncertain in listOf(true, false).shuffled(random)) {
            seek(Seek.BEGIN)
            poll()
            val h = tokens.last().first.record!!.first
            input.sticky = LostReplies(pool).apply {
                loseWrite = true
                recoveries = if (uncertain) 1 else 0
            }
            // Each checkout for the write and its recovery must see the same fault.
            try {
                step("lose write reply, lose fence=$uncertain") {
                    h.generation++
                    if (uncertain) {
                        assertEquals(UNKNOWN, assertThrows(CommitException::class.java) { reader.commit() }.outcome)
                        pending = h to h.position
                        model.reset()
                    } else outcome(model.save(null, Save.PLAIN), false) { reader.commit() }
                }
            } finally { input.sticky = null }
            if (uncertain) {
                step("seek while unresolved") { assertThrows(IllegalStateException::class.java) { reader.seekToEnd(h.p) } }
                save()
                h.saved = checkNotNull(pending).second
                h.position = h.saved
                h.lastDelivery = h.saved
                pending = null
            }
            poll()
        }
    }

    private fun cancel() {
        poll()
        step("cancel blocked acknowledgement") {
            audit.autoCommit = false
            try {
                audit.createStatement().use { it.execute("SELECT FROM jpgmq.assignments FOR UPDATE") }
                val task = FutureTask { assertThrows(CommitException::class.java) { reader.commit() } }
                Thread.startVirtualThread(task)
                waitForBlocker(audit)
                audit.createStatement().use { s ->
                    s.executeQuery("""
                        SELECT pg_cancel_backend(pid) FROM pg_stat_activity
                        WHERE datname=current_database() AND pg_backend_pid()=ANY(pg_blocking_pids(pid))
                    """).use { r -> assertTrue(r.next() && r.getBoolean(1) && !r.next()) }
                }
                val error = task.get(5, SECONDS)
                assertEquals(NOT_COMMITTED, error.outcome)
                assertEquals("57014", error.sqlState)
                model.reset()
            } finally {
                audit.rollback()
                audit.autoCommit = true
            }
        }
        save()
        poll()
    }

    private fun membership() {
        for (lease in listOf(true, false).shuffled(random)) {
            if (buffered) seek(Seek.BEGIN)
            poll()
            if (lease) drainBuffered()
            step(if (lease) "expire lease" else "change server incarnation") {
                val field = if (lease) "lease_until" else "server_started"
                db.execute("UPDATE jpgmq.members SET $field='-infinity'")
            }
            if (lease) save() else step("refuse old server write") {
                assertEquals(NOT_COMMITTED, assertThrows(CommitException::class.java) { reader.commit() }.outcome)
                model.reset()
            }
            model.reset() // Rejoining replaces even a fully acknowledged ownership.
            parts.forEach { it.generation++ }
            poll(events = listOf("lost" to all.toSet(), "assigned" to all.toSet()))
            save(tokens.lastIndex - 1)
        }
    }

    private fun takeover() {
        val peer = Membership(source, config, all.map { it.topic })
        lateinit var member: Member
        step("peer takes every partition before handoff") {
            waiting { _, result ->
                db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                member = peer.join()
                assertEquals(parts.size.toString(), scalar("SELECT count(*) FROM jpgmq.assignments WHERE member_id='${member.id}'"))
                parts.forEach { it.generation++ }
                reader.wakeup()
                assertInstanceOf(WakeupException::class.java, result.get(5, SECONDS).exceptionOrNull())
            }
            model.advanceChunk()
        }
        model.reset()
        parts.forEach { it.owned = false }
        poll(events = listOf("lost" to all.toSet()))
        step("peer gives ownership back") {
            peer.rebalance(member)
            parts.forEach { it.generation++ }
        }
        parts.forEach { it.owned = true }
        poll(events = listOf("assigned" to all.toSet()))
    }

    private fun handover() {
        // Only the last two partitions compete. The holder keeps the first
        // of those two, independently of the members' UUIDs.
        val h = parts.last()
        val one = setOf(h.p)
        seek(Seek.END, parts.dropLast(1))
        poll()
        drainBuffered()
        val peer = Membership(source, config, all.takeLast(2).map { it.topic }.distinct())
        lateinit var member: Member
        step("request while the old snapshot is in flight") {
            waiting { _, result ->
                member = peer.join()
                reader.wakeup()
                assertInstanceOf(WakeupException::class.java, result.get(5, SECONDS).exceptionOrNull())
            }
            assertEquals("1", scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL"))
        }
        poll(frozen = h, events = listOf("revoked" to one))
        save()
        h.generation++
        h.owned = false
        poll()
        assertEquals(
            member.id.toString(),
            scalar("SELECT member_id FROM jpgmq.assignments WHERE topic_id=${h.p.topic.id} AND partition_id=${h.p.partition}"),
        )
        step("peer leaves") {
            peer.rebalance(member)
            h.generation++
        }
        h.owned = true
        poll(events = listOf("assigned" to one))
    }

    private fun withdrawal() {
        val h = parts.last()
        val kept = parts.dropLast(1).random(random)
        seek(Seek.END)
        // Leave unpaid work on both partitions, with no buffered suffix.
        for (part in listOf(kept, h)) seek(Seek.OFFSET, listOf(part), HEAD - 2)
        val first = tokens.size
        repeat(4) { poll() }
        val peer = Membership(source, config, all.takeLast(2).map { it.topic }.distinct())
        val other = peer.join()
        try {
            step("peer requests ${h.p}") {
                assertEquals("1", scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL"))
            }
            save(first)
        } finally { peer.rebalance(other) }
        step("withdraw before revoke and expire during read") {
            assertEquals("0", scalar("SELECT count(*) FROM jpgmq.assignments WHERE next_member_id IS NOT NULL"))
            input.next = clock.expireOnRead(pool, config)
        }
        if (listening) model.reacquire(h)
        val one = setOf(h.p)
        poll(events = listOf("lost" to one, "assigned" to one))
    }

    private fun badHead() {
        val h = parts.random(random)
        seek(Seek.OFFSET, listOf(h), HEAD + 1)
        step("read past head") {
            val error = assertThrows(DataLossException::class.java) { reader.poll(ZERO) }
            assertEquals(h.p, error.topicPartition)
            assertEquals(HEAD + 1, error.position)
            assertEquals(HEAD, error.head)
            if (listening) model.allowBareCommit()
            model.reset()
        }
        seek(Seek.BEGIN)
    }

    private fun gaps() {
        val allTopics = parts.map { it.p.topic }.distinct()
        // In wide subscriptions keep the extra DELETE topics intact so another read group always has live records.
        val targets = buildList {
            allTopics.filter { it.compacted }.forEach(::add)
            allTopics.firstOrNull { !it.compacted }?.let(::add)
        }.shuffled(random)
        for (t in targets) {
            topic = t
            val affected = parts.filter { it.p.topic == t }
            val others = parts.filter { it.p.topic != t && it.beginning < HEAD }
            seek(Seek.END)
            seek(Seek.BEGIN, affected)
            if (others.isNotEmpty()) seek(Seek.BEGIN, others)
            // Deliver one record on each affected partition so position = 1 < HEAD before cleaning,
            // leaving an unresolved gap when history is cleaned.
            for (h in affected) {
                if (!buffered) {
                    for (o in parts) if (o != h && !o.paused) pause(o, true)
                    if (h.paused) pause(h, false)
                    poll()
                    save()
                }
            }
            resumeAll()
            step("clean ${t.config.name}") {
                rotate()
                if (t.compacted) {
                    repeat(6) {
                        if (scalar("SELECT bool_and(forgotten_to=$HEAD) FROM jpgmq.floors WHERE topic_id=${t.id}") != "t") {
                            maintain(source)
                        }
                    }
                    assertEquals("t", scalar("SELECT bool_and(forgotten_to=$HEAD) FROM jpgmq.floors WHERE topic_id=${t.id}"))
                } else {
                    expire(0)
                    assertEquals(t.id, maintain(source))
                    affected.forEach { it.beginning = HEAD }
                }
                db.execute("UPDATE jpgmq.topics SET next_run='infinity'")
                affected.forEach { it.gapUntil = HEAD }
            }
            // Exercise unresolved gaps across pause/resume, set-aside, timed-out poll, callback pause, and partial seek.
            val first = affected.first()
            val modes = buildList {
                add("report-pause-resume")
                add("timed-out-pause")
                if (listening) add("callback-pause")
                if (affected.size > 1) add("two-gaps-resolve-one")
            }.shuffled(random)
            for (mode in modes) {
                if (!first.hasGap) continue
                when (mode) {
                    "report-pause-resume" -> {
                        // Pause non-affected so poll hits the gap, then pause/resume or set aside and deliver elsewhere.
                        for (o in others) if (!o.paused) pause(o, true)
                        if (first.paused) pause(first, false)
                        gapPoll()
                        pause(first, true)
                        for (o in others) if (o.paused) pause(o, false)
                        if (others.isNotEmpty()) {
                            seek(Seek.BEGIN, others)
                            gapPoll()
                            save()
                        } else if (affected.size > 1) {
                            val sibling = affected.last()
                            if (!sibling.hasGap) {
                                gapPoll()
                                save()
                            }
                        }
                        pause(first, false)
                        gapPoll()
                        save()
                    }
                    "timed-out-pause" -> {
                        resumeAll()
                        if (others.isNotEmpty()) seek(Seek.BEGIN, others)
                        val gate = FetchGate(pool)
                        input.next = gate
                        try {
                            step("time out with gap fetch held") {
                                val empty = reader.poll(Duration.ofNanos(1))
                                gate.entered.pass()
                                assertTrue(empty.isEmpty())
                                tokens.add(Ticket(emptyMap(), null) to empty)
                            }
                            pause(first, true, deferred = true)
                        } finally {
                            gate.proceed.countDown()
                        }
                        gapPoll()
                        save()
                        pause(first, false)
                        gapPoll()
                        save()
                    }
                    "callback-pause" -> {
                        resumeAll()
                        if (others.isNotEmpty()) seek(Seek.BEGIN, others)
                        step("expire lease before callback pause") {
                            db.execute("UPDATE jpgmq.members SET lease_until='-infinity'")
                        }
                        model.reset()
                        parts.forEach { it.generation++ }
                        pauseOnAssign = setOf(first.p)
                        try {
                            gapPoll()
                        } finally {
                            pauseOnAssign = emptySet()
                        }
                        save()
                        pause(first, false)
                        gapPoll()
                        save()
                    }
                    "two-gaps-resolve-one" -> {
                        resumeAll()
                        if (others.isNotEmpty()) seek(Seek.BEGIN, others)
                        val reported = gapPoll()
                        val toResolve = reported ?: first
                        if (t.compacted) seek(Seek.CLEAR, listOf(toResolve)) else seek(Seek.OFFSET, listOf(toResolve), HEAD)
                        // The other gapped partition must still remain at its gap across polls and commits.
                        repeat(3) {
                            gapPoll()
                            save()
                        }
                    }
                }
            }
            // Random steps while any gap remains unresolved: pause, resume, poll, commit, seek non-gapped.
            repeat(6) {
                val h = parts.random(random)
                when (random.nextInt(5)) {
                    0, 1 -> gapPoll()
                    2 -> save()
                    3 -> pause(h, !h.paused)
                    4 -> {
                        val safe = parts.filter { !it.hasGap && it.beginning < HEAD }
                        if (safe.isNotEmpty()) seek(Seek.BEGIN, listOf(safe.random(random)))
                    }
                }
            }
            // Now resolve every remaining gap on affected partitions and confirm allowed skip works.
            resumeAll()
            for (h in affected.filter { it.hasGap }) {
                for (o in parts) if (o != h && !o.paused) pause(o, true)
                val seen = gapPoll()
                assertEquals(h, seen, "unresolved gap on ${h.p} was not reported before seek")
                resumeAll()
                if (t.compacted) {
                    val covered = h.accounted + h.reported
                    seek(Seek.CLEAR, listOf(h))
                    h.accounted.addAll(covered)
                    if (random.nextBoolean()) {
                        pause(h, true)
                        gapPoll()
                        pause(h, false)
                    }
                    for (o in parts) if (o != h && !o.paused) pause(o, true)
                    step("allowed skip after restart ${h.p}") {
                        val batch = reader.poll(ZERO)
                        assertTrue(batch.isEmpty())
                        tokens.add(model.observeDelivery(null, skips = listOf(h)) to batch)
                    }
                    save(tokens.lastIndex, Save.EFFECTS)
                    resumeAll()
                } else {
                    seek(Seek.OFFSET, listOf(h), HEAD)
                    gapPoll()
                }
            }
        }
    }

    private fun gapPoll(): History? {
        var reported: History? = null
        step("gapPoll token=${tokens.size}") {
            try {
                val batch = reader.poll(ZERO)
                notices.clear()
                val rec = batch.singleOrNull()?.let { r ->
                    parts.single { it.p == r.topicPartition } to r.offset
                }
                val skips = parts.filter {
                    it.p.topic.compacted && it.owned && !it.paused && !it.hasGap &&
                        it.position < HEAD && reader.position(it.p) == HEAD && rec?.first != it
                }
                tokens.add(model.observeDelivery(rec, skips = skips) to batch)
            } catch (error: ExpiredMessagesException) {
                notices.clear()
                if (listening) model.allowBareCommit()
                model.owners.forEach { it.observed = true }
                val h = parts.single { it.p == error.topicPartition }
                assertTrue(h.hasGap, "unexpected ExpiredMessagesException on non-gapped ${h.p}")
                assertEquals(h.position, error.from, "gap from mismatch on ${h.p}")
                assertEquals(h.gapUntil, error.until, "gap until mismatch on ${h.p}")
                h.reported.addAll(error.from until error.until)
                model.stagedGap = h
                reported = h
            }
        }
        return reported
    }

    private fun shortClose() {
        // Ensure buffered records from earlier scenarios do not satisfy waiting()'s poll locally.
        seek(Seek.END)
        step("close behind a held reply") {
            waiting { _, result ->
                assertThrows(TimeoutException::class.java) { reader.close(ZERO) }
                assertInstanceOf(IllegalStateException::class.java, result.get(5, SECONDS).exceptionOrNull())
                closing = true
                verify()
            }
            reader.close()
            closed = true
            parts.forEach { it.generation++ }
        }
        step("closed") {
            reader.wakeup()
            assertThrows(IllegalStateException::class.java) { reader.poll(ZERO) }
            reader.close()
        }
    }

    private class Switch(private val source: DataSource) : DataSource by source {
        var next: DataSource? = null
        var sticky: DataSource? = null
        override fun getConnection(): Connection = (next ?: sticky ?: source).also { next = null }.connection
    }
}
