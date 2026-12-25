package io.github.jocube.jpgmq

import io.opentelemetry.api.OpenTelemetry
import java.sql.Connection
import java.sql.Types
import java.time.Duration
import java.util.UUID
import javax.sql.DataSource

/** First start only. LATEST starts at the head, EARLIEST at the retention floor. Neither skips a later expiry. */
public enum class AutoOffsetReset { LATEST, EARLIEST }

/**
 * Reader settings for one group. Group names follow topic naming rules.
 * The block runs on this thread. Invalid settings throw [IllegalArgumentException].
 */
public class ConsumerConfig @JvmOverloads constructor(
    public val groupId: String,
    configure: Configure<Options> = Configure {},
) {
    /** Mutable defaults for the configuration block. Later changes do not affect the handle. */
    public class Options internal constructor() {
        /** Participate in the automatic cleaner shared by this pool. */
        public var automaticCleanup: Boolean = true
        /** Request cancellation per library statement after this many whole milliseconds. Excludes pool checkout. */
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        /** Where to start a partition without a saved position. */
        public var autoOffsetReset: AutoOffsetReset = AutoOffsetReset.LATEST
        /** Maximum records per poll, from 1 to 8192. */
        public var maxPollRecords: Int = 500
        /** Lease duration without renewal before takeover. */
        public var sessionTimeout: Duration = Duration.ofSeconds(45)
        /** Longest pause between polls before another member can take over. */
        public var maxPollInterval: Duration = Duration.ofMinutes(5)
        /** Soft byte budget across the subscription. One last row can cross it. */
        public var fetchMaxBytes: Int = MIB
        /** Maximum backoff between empty reads, also capped at one third of the poll interval. */
        public var fetchMaxWait: Duration = Duration.ofMillis(500)
        /** Instance for this handle. Null selects the global instance at construction. */
        public var openTelemetry: OpenTelemetry? = null
    }

    internal val heartbeatInterval: Long get() = minOf(sessionTimeout, maxPollInterval).toNanos() / 3

    public val automaticCleanup: Boolean
    public val requestTimeout: Duration
    public val autoOffsetReset: AutoOffsetReset
    public val maxPollRecords: Int
    public val sessionTimeout: Duration
    public val maxPollInterval: Duration
    public val fetchMaxBytes: Int
    public val fetchMaxWait: Duration
    public val openTelemetry: OpenTelemetry?

    init {
        val options = configure.options(Options())
        automaticCleanup = options.automaticCleanup
        requestTimeout = options.requestTimeout
        openTelemetry = options.openTelemetry
        requestTimeout.requestMillis()
        autoOffsetReset = options.autoOffsetReset
        maxPollRecords = options.maxPollRecords
        sessionTimeout = options.sessionTimeout
        maxPollInterval = options.maxPollInterval
        fetchMaxWait = options.fetchMaxWait
        fetchMaxBytes = options.fetchMaxBytes
        require(fetchMaxBytes > 0) { "fetchMaxBytes must be positive." }
        checkName(groupId, "Group ID")
        require(maxPollRecords in 1..MAX_RECORDS) { "maxPollRecords must be between 1 and $MAX_RECORDS." }
        for (timeout in listOf(sessionTimeout, maxPollInterval, fetchMaxWait)) {
            require(timeout > Duration.ZERO && timeout <= Duration.ofDays(1) && timeout.nano % 1_000_000 == 0) {
                "Use positive whole milliseconds up to one day."
            }
        }
    }
}

internal data class Member(val group: Long, val topics: Map<Long, Topic>, val id: UUID)

// A lease may expire before a handover, but a different server invalidates
// the incarnation immediately, even if its assignment and offset match.
internal const val currentMember = """
    SELECT group_id,member_id FROM jpgmq.members
    WHERE group_id=? AND member_id=? AND server_started=pg_postmaster_start_time()
"""

internal class Membership(source: DataSource, private val config: ConsumerConfig, private val topics: List<Topic>) {
    private val source = TimedSource(source, config.requestTimeout)
    private val lease = minOf(config.sessionTimeout, config.maxPollInterval).toMillis()

    fun join(previous: Member? = null): Member = source.transaction { c ->
        c.prepareStatement("INSERT INTO jpgmq.groups(name) VALUES (?) ON CONFLICT DO NOTHING").use {
            it.setString(1, config.groupId)
            it.executeUpdate()
        }
        val member = Member(checkNotNull(lockGroup(c)), topics.associateBy { it.id }, UUID.randomUUID())
        // A standby can lose the join itself. Never sample LATEST twice
        // on a live handle, even when there are no surviving positions.
        val earliest = previous != null || config.autoOffsetReset == AutoOffsetReset.EARLIEST
        val pending = if (topics.size <= TOPICS_PER_READ) topics else {
            val present = c.prepareStatement("SELECT DISTINCT topic_id FROM jpgmq.assignments WHERE group_id=?").use {
                it.setLong(1, member.group)
                it.executeQuery().use { r -> buildSet { while (r.next()) add(r.getLong(1)) } }
            }
            topics.filter { it.id !in present }
        }
        var inserted = 0
        // Topics that only read heads and floors touch no log leaves, so insert them in one statement.
        val (direct, scanning) = if (pending.size <= TOPICS_PER_READ) emptyList<Topic>() to pending
            else pending.partition { !earliest || it.compacted }
        if (direct.isNotEmpty()) {
            c.prepareStatement("""
                INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position,started_at,start_target,eligible,restarts)
                SELECT ?,h.topic_id,h.partition_id,
                       CASE WHEN f.topic_id IS NOT NULL AND ? THEN f.expired_to ELSE h.next_offset END,
                       f.compacted_to,
                       CASE WHEN f.topic_id IS NOT NULL THEN h.next_offset END,
                       CASE WHEN f.topic_id IS NOT NULL THEN ? END,
                       CASE WHEN f.topic_id IS NOT NULL THEN 0::bigint END
                FROM jpgmq.heads h LEFT JOIN jpgmq.floors f USING (topic_id,partition_id)
                WHERE h.topic_id=ANY(?::bigint[]) AND NOT EXISTS (
                    SELECT FROM jpgmq.assignments WHERE group_id=? AND topic_id=h.topic_id
                )
            """).use {
                it.setLong(1, member.group)
                it.setBoolean(2, earliest)
                it.setBoolean(3, earliest)
                it.setObject(4, direct.map { t -> t.id }.toLongArray(), Types.ARRAY)
                it.setLong(5, member.group)
                inserted += it.executeUpdate()
            }
        }
        for (chunk in scanning.chunked(TOPICS_PER_READ)) {
            val starts = chunk.joinToString(" UNION ALL ") { initialPositions(member.group, it, earliest) }
            c.createStatement().use {
                inserted += it.executeUpdate("""
                    INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position,started_at,start_target,eligible,restarts)
                    $starts
                """)
            }
        }
        c.prepareStatement("""
            INSERT INTO jpgmq.members(group_id,member_id,topics,lease_until)
            VALUES (?, ?, ?, clock_timestamp() + ? * interval '1 millisecond')
        """).use {
            it.setLong(1, member.group)
            it.setObject(2, member.id)
            it.setObject(3, member.topics.keys.toLongArray(), Types.ARRAY)
            it.setLong(4, lease)
            it.executeUpdate()
        }
        balance(c, member.group, previous, missingStarts = previous != null && inserted > 0)
        member
    }

    private fun initialPositions(group: Long, topic: Topic, earliest: Boolean): String {
        val id = topic.id
        val start = when {
            !earliest -> "h.next_offset"
            topic.compacted -> "f.expired_to"
            else -> """
                coalesce((SELECT base_offset FROM jpgmq.log_$id
                    WHERE partition_id=h.partition_id ORDER BY last_offset LIMIT 1), h.next_offset)
            """
        }
        val bounds = if (topic.compacted) "f.compacted_to,h.next_offset,$earliest,0::bigint"
            else "NULL::bigint,NULL::bigint,NULL::boolean,NULL::bigint"
        return """
            SELECT $group,$id,h.partition_id,$start,$bounds FROM jpgmq.heads h
            ${if (topic.compacted) "JOIN jpgmq.floors f USING (topic_id,partition_id)" else ""}
            WHERE h.topic_id=$id AND NOT EXISTS (
                SELECT FROM jpgmq.assignments WHERE group_id=$group AND topic_id=$id
            )
        """
    }

    fun rebalance(leaving: Member? = null) = source.transaction { c ->
        // The new primary may never have seen this group.
        val group = lockGroup(c) ?: return@transaction
        balance(c, group, leaving)
    }

    private fun lockGroup(c: Connection): Long? = c.prepareStatement("""
        SELECT id,current_setting('transaction_isolation') FROM jpgmq.groups WHERE name=? FOR NO KEY UPDATE
    """).use {
        it.setString(1, config.groupId)
        it.executeQuery().use rows@{ r ->
            if (!r.next()) return@rows null
            val level = r.getString(2)
            check(level == "read committed") { "Consumer groups require READ COMMITTED. Found ${level.uppercase()}." }
            r.getLong(1)
        }
    }

    private fun balance(c: Connection, group: Long, leaving: Member?, missingStarts: Boolean = false) {
        val scope = "group_id=$group"
        // Take the member locks before testing expiry. A heartbeat may have finished while we waited.
        val stale = "server_started<>pg_postmaster_start_time()"
        val serverChanged = c.createStatement().use {
            it.executeQuery("""
                SELECT bool_or($stale) FROM (
                    SELECT server_started FROM jpgmq.members WHERE $scope ORDER BY member_id FOR NO KEY UPDATE
                ) locked
            """).use { rows -> rows.next(); rows.getBoolean(1) }
        }
        c.prepareStatement("DELETE FROM jpgmq.members WHERE $scope AND (member_id=? OR lease_until<=clock_timestamp() OR $stale)").use {
            it.setObject(1, leaving?.id)
            it.executeUpdate()
        }
        val subscribers = mutableMapOf<Long, MutableList<UUID>>()
        c.createStatement().use {
            it.executeQuery("SELECT member_id,unnest(topics) FROM jpgmq.members WHERE $scope").use { r ->
                while (r.next()) subscribers.getOrPut(r.getLong(2)) { mutableListOf() }.add(r.getObject(1, UUID::class.java))
            }
        }
        val owners = linkedMapOf<Long, MutableList<Owner>>()
        c.createStatement().use {
            it.executeQuery("""
                SELECT topic_id,partition_id,member_id,next_member_id FROM jpgmq.assignments WHERE $scope ORDER BY topic_id,partition_id
            """).use { r ->
                while (r.next()) {
                    val rows = owners.getOrPut(r.getLong(1)) { mutableListOf() }
                    check(rows.size == r.getInt(2)) { "Missing assignment in topic ${r.getLong(1)} at partition ${rows.size}." }
                    rows.add(Owner(r.getObject(3, UUID::class.java), r.getObject(4, UUID::class.java)))
                }
            }
        }
        val totals = mutableMapOf<UUID, Int>()
        val changes = buildList {
            for ((topic, previous) in owners) {
                val live = subscribers[topic].orEmpty()
                val next = stickyOwners(previous.map { it.current }, live, totals)
                val eligible = live.toHashSet()
                for ((p, old) in previous.withIndex()) {
                    val owner = if (old.current in eligible && old.current != next[p]) Owner(old.current, next[p])
                        else Owner(next[p], null)
                    if (old != owner) add(Transfer(topic, p, owner))
                }
            }
        }
        val moved = if (changes.isEmpty()) 0 else c.prepareStatement(sharingSql).use {
            it.setObject(1, changes.map { change -> change.topic }.toLongArray(), Types.ARRAY)
            it.setObject(2, changes.map { change -> change.partition }.toIntArray(), Types.ARRAY)
            it.setArray(3, c.createArrayOf("uuid", changes.map { change -> change.owner.current }.toTypedArray()))
            it.setArray(4, c.createArrayOf("uuid", changes.map { change -> change.owner.next }.toTypedArray()))
            it.setLong(5, group)
            it.executeUpdate()
        }
        val retry = moved != changes.size
        c.createStatement().use {
            it.executeUpdate("UPDATE jpgmq.members SET rebalance=$retry WHERE $scope AND rebalance<>$retry")
        }
        when {
            missingStarts -> warning(Consumer::class.java,
                "Group ${config.groupId} lost saved positions. Replaying those partitions from the earliest retained messages.")
            serverChanged -> warning(Consumer::class.java,
                "PostgreSQL restarted or the primary changed. Group ${config.groupId} is rejoining at its saved positions.")
        }
    }

    // The group lock serializes a release with sharing. Use the locked
    // successor, which may have changed. Even a withdrawn request fences
    // a delayed duplicate before the holder can resume fetching.
    fun release(member: Member, giving: Map<TopicPartition, Long>): Unit = source.borrow { c ->
        c.prepareStatement("""
            WITH wanted(t,p,g) AS MATERIALIZED (SELECT * FROM unnest(?::bigint[],?::int[],?::bigint[])),
            held AS MATERIALIZED (
                SELECT a.group_id,a.topic_id,a.partition_id,a.member_id,a.next_member_id,a.generation,w.g
                FROM jpgmq.assignments a JOIN wanted w ON a.topic_id=w.t AND a.partition_id=w.p
                WHERE (a.group_id,a.member_id)=(
                    SELECT g.id,m.member_id FROM jpgmq.groups g JOIN ($currentMember) m ON m.group_id=g.id
                    FOR NO KEY UPDATE OF g
                )
                ORDER BY a.topic_id,a.partition_id FOR NO KEY UPDATE OF a
            )
            UPDATE jpgmq.assignments a
            SET member_id=coalesce(h.next_member_id,h.member_id),next_member_id=NULL,generation=h.generation+1
            FROM held h WHERE (a.group_id,a.topic_id,a.partition_id)=(h.group_id,h.topic_id,h.partition_id)
                AND h.generation=h.g
            RETURNING 1
        """).use {
            it.setObject(1, giving.keys.map { p -> p.topic.id }.toLongArray(), Types.ARRAY)
            it.setObject(2, giving.keys.map { p -> p.partition }.toIntArray(), Types.ARRAY)
            it.setObject(3, giving.values.toLongArray(), Types.ARRAY)
            it.setLong(4, member.group)
            it.setObject(5, member.id)
            it.executeQuery().close()
        }
    }

    fun heartbeat(member: Member, deadline: Long, stopping: () -> Boolean = { false }): Boolean = source.borrow { c ->
        c.prepareStatement("""
            WITH held AS MATERIALIZED (
                SELECT group_id,member_id,lease_until FROM jpgmq.members
                WHERE group_id=? AND member_id=? AND server_started=pg_postmaster_start_time() FOR NO KEY UPDATE
            )
            UPDATE jpgmq.members m SET lease_until=statement_timestamp() + ? * interval '1 millisecond'
            FROM held h WHERE (m.group_id,m.member_id)=(h.group_id,h.member_id)
              AND h.lease_until>clock_timestamp() AND h.lease_until<statement_timestamp() + ? * interval '1 millisecond'
            RETURNING 1
        """).use {
            it.setLong(1, member.group)
            it.setObject(2, member.id)
            // Checkout may have consumed most of the remaining poll interval.
            val remaining = minOf(lease, (deadline - System.nanoTime()) / 1_000_000)
            if (remaining <= 0 || stopping()) return false
            it.setLong(3, remaining)
            it.setLong(4, remaining)
            it.executeQuery().use { rows -> rows.next() }
        }
    }
}

// Carry the whole primary key through the lock. Repeating the group
// constant in the UPDATE makes a newly joined group look like one row
// after ANALYZE and can rescan every locked row for every assignment.
internal const val sharingSql: String = """
    WITH wanted(t,p,m,n) AS MATERIALIZED (SELECT * FROM unnest(?::bigint[],?::int[],?::uuid[],?::uuid[])),
    ready AS MATERIALIZED (
        SELECT a.group_id,a.topic_id,a.partition_id,w.m,w.n FROM jpgmq.assignments a
        JOIN wanted w ON a.topic_id=w.t AND a.partition_id=w.p WHERE a.group_id=?
        ORDER BY a.topic_id,a.partition_id FOR NO KEY UPDATE OF a SKIP LOCKED
    )
    UPDATE jpgmq.assignments a SET member_id=r.m,next_member_id=r.n,
        generation=generation+(a.member_id IS DISTINCT FROM r.m)::int
    FROM ready r WHERE (a.group_id,a.topic_id,a.partition_id)=(r.group_id,r.topic_id,r.partition_id)
"""

private data class Owner(val current: UUID?, val next: UUID?)
private data class Transfer(val topic: Long, val partition: Int, val owner: Owner)

internal fun stickyOwners(
    owners: List<UUID?>,
    members: List<UUID>,
    totals: MutableMap<UUID, Int> = mutableMapOf(),
): List<UUID?> {
    if (members.isEmpty()) return List(owners.size) { null }
    val ordered = members.sortedBy(UUID::toString)
    val counts = ordered.associateWith { 0 }.toMutableMap()
    owners.forEach { owner -> if (owner != null && owner in counts) counts[owner] = counts.getValue(owner) + 1 }
    val base = owners.size / ordered.size
    val extra = ordered.sortedWith(compareBy<UUID> { totals.getOrDefault(it, 0) }
        .thenByDescending { counts.getValue(it) > base })
        .take(owners.size % ordered.size).toSet()
    val remaining = ordered.associateWith { base + if (it in extra) 1 else 0 }.toMutableMap()
    for ((member, share) in remaining) totals[member] = totals.getOrDefault(member, 0) + share
    val result = owners.map { owner ->
        if (owner != null && remaining.getOrDefault(owner, 0) > 0) {
            remaining[owner] = remaining.getValue(owner) - 1
            owner
        } else null
    }.toMutableList()
    var index = 0
    for (member in ordered) {
        repeat(remaining.getValue(member)) {
            while (result[index] != null) index++
            result[index++] = member
        }
    }
    return result
}
