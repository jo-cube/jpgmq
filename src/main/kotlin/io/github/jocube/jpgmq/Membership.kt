package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.Types
import java.time.Duration
import java.util.UUID
import javax.sql.DataSource

public enum class AutoOffsetReset { LATEST, EARLIEST }

public class ConsumerConfig @JvmOverloads constructor(
    public val groupId: String,
    configure: Configure<Options> = Configure {},
) {
    public val requestTimeout: Duration
    public class Options internal constructor() {
        public var requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT
        public var autoOffsetReset: AutoOffsetReset = AutoOffsetReset.LATEST
        public var maxPollRecords: Int = 500
        public var sessionTimeout: Duration = Duration.ofSeconds(45)
        public var maxPollInterval: Duration = Duration.ofMinutes(5)
        public var fetchMaxBytes: Int = MIB
        public var fetchMaxWait: Duration = Duration.ofMillis(500)
    }

    public val autoOffsetReset: AutoOffsetReset
    public val maxPollRecords: Int
    public val sessionTimeout: Duration
    public val maxPollInterval: Duration
    public val fetchMaxBytes: Int
    internal val heartbeatInterval: Long get() = minOf(sessionTimeout, maxPollInterval).toNanos() / 3
    public val fetchMaxWait: Duration

    init {
        val options = configure.options(Options())
        requestTimeout = options.requestTimeout
        requestTimeout.requestMillis()
        autoOffsetReset = options.autoOffsetReset
        maxPollRecords = options.maxPollRecords
        sessionTimeout = options.sessionTimeout
        maxPollInterval = options.maxPollInterval
        fetchMaxWait = options.fetchMaxWait
        fetchMaxBytes = options.fetchMaxBytes
        require(fetchMaxBytes > 0) { "fetchMaxBytes must be positive." }
        require(groupId.matches(Regex("[A-Za-z0-9._-]{1,249}")) && groupId != "." && groupId != "..") {
            "Use 1–249 ASCII letters, digits, dots, underscores or hyphens, excluding . and .."
        }
        require(maxPollRecords in 1..MAX_RECORDS) { "maxPollRecords must be between 1 and $MAX_RECORDS." }
        for (timeout in listOf(sessionTimeout, maxPollInterval, fetchMaxWait)) {
            require(timeout > Duration.ZERO && timeout <= Duration.ofDays(1) && timeout.nano % 1_000_000 == 0) {
                "Use positive whole milliseconds up to one day."
            }
        }
    }
}

internal data class Member(val group: Long, val topic: Topic, val id: UUID)

internal class Membership(source: DataSource, private val config: ConsumerConfig, val topic: Topic) {
    private val source = TimedSource(source, config.requestTimeout)
    private val lease = minOf(config.sessionTimeout, config.maxPollInterval).toMillis()

    fun join(): Member = source.transaction { c ->
        c.prepareStatement("INSERT INTO jpgmq.groups(name) VALUES (?) ON CONFLICT DO NOTHING").use {
            it.setString(1, config.groupId)
            it.executeUpdate()
        }
        val member = Member(lockGroup(c), topic, UUID.randomUUID())
        val group = member.group
        val id = topic.id
        val start = when (config.autoOffsetReset) {
            AutoOffsetReset.LATEST -> "h.next_offset"
            AutoOffsetReset.EARLIEST -> if (topic.compacted) "f.expired_to" else """
                coalesce((SELECT base_offset FROM jpgmq.log_$id
                    WHERE partition_id=h.partition_id ORDER BY last_offset LIMIT 1), h.next_offset)
            """
        }
        // The group lock serializes creation. Never resample these on takeover.
        val bounds = if (topic.compacted) ",started_at,start_target,eligible,restarts" else ""
        val initial = if (topic.compacted) ",f.compacted_to,h.next_offset,${config.autoOffsetReset == AutoOffsetReset.EARLIEST},0" else ""
        c.createStatement().use {
            it.executeUpdate("""
                INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position$bounds)
                SELECT $group,$id,h.partition_id,$start$initial FROM jpgmq.heads h
                ${if (topic.compacted) "JOIN jpgmq.floors f USING (topic_id,partition_id)" else ""}
                WHERE h.topic_id=$id AND NOT EXISTS (
                    SELECT FROM jpgmq.assignments WHERE group_id=$group AND topic_id=$id
                )
            """)
        }
        c.prepareStatement("""
            INSERT INTO jpgmq.members(group_id,member_id,topic_id,lease_until)
            VALUES (?, ?, ?, clock_timestamp() + ? * interval '1 millisecond')
        """).use {
            it.setLong(1, group)
            it.setObject(2, member.id)
            it.setLong(3, id)
            it.setLong(4, lease)
            it.executeUpdate()
        }
        balance(c, group)
        member
    }

    fun rebalance(leaving: Member? = null) = source.transaction { c ->
        balance(c, lockGroup(c), leaving)
    }

    private fun lockGroup(c: Connection) = c.prepareStatement("""
        SELECT id FROM jpgmq.groups WHERE name=? AND current_setting('transaction_isolation')='read committed'
        FOR NO KEY UPDATE
    """).use {
        it.setString(1, config.groupId)
        it.executeQuery().use { r -> check(r.next()) { "Missing group or wrong transaction isolation." }; r.getLong(1) }
    }

    private fun balance(c: Connection, group: Long, leaving: Member? = null) {
        val scope = "group_id=$group AND topic_id=${topic.id}"
        // Take the member locks before testing expiry. A heartbeat may have finished while we waited.
        c.createStatement().use {
            it.executeQuery("SELECT member_id FROM jpgmq.members WHERE $scope ORDER BY member_id FOR NO KEY UPDATE")
                .use { rows -> while (rows.next()) { /* drain the lock query */ } }
        }
        c.prepareStatement("DELETE FROM jpgmq.members WHERE $scope AND (member_id=? OR lease_until<=clock_timestamp())").use {
            it.setObject(1, leaving?.id)
            it.executeUpdate()
        }
        val active = c.createStatement().use {
            it.executeQuery("SELECT member_id FROM jpgmq.members WHERE $scope").use { r ->
                buildList { while (r.next()) add(r.getObject(1, UUID::class.java)) }
            }
        }
        val owners = c.createStatement().use {
            it.executeQuery("SELECT member_id FROM jpgmq.assignments WHERE $scope ORDER BY partition_id").use { r ->
                buildList { while (r.next()) add(r.getObject(1, UUID::class.java)) }
            }
        }
        check(owners.size == topic.config.partitions) { "Incomplete assignments for ${topic.config.name}." }
        val next = stickyOwners(owners, active)
        val changes = owners.indices.filter { owners[it] != next[it] }
        val moved = if (changes.isEmpty()) 0 else c.prepareStatement("""
            WITH wanted(p,m) AS MATERIALIZED (SELECT * FROM unnest(?::int[],?::uuid[])),
            ready AS MATERIALIZED (
                SELECT partition_id FROM jpgmq.assignments WHERE $scope AND partition_id IN (SELECT p FROM wanted)
                ORDER BY partition_id FOR NO KEY UPDATE SKIP LOCKED
            )
            UPDATE jpgmq.assignments SET member_id=w.m,generation=generation+1
            FROM ready r JOIN wanted w ON w.p=r.partition_id
            WHERE $scope AND assignments.partition_id=w.p
        """).use {
            it.setObject(1, changes.toIntArray(), Types.ARRAY)
            it.setArray(2, c.createArrayOf("uuid", changes.map { p -> next[p] }.toTypedArray()))
            it.executeUpdate()
        }
        val retry = moved != changes.size
        c.createStatement().use {
            it.executeUpdate("UPDATE jpgmq.members SET rebalance=$retry WHERE $scope AND rebalance<>$retry")
        }
    }

    fun heartbeat(member: Member, deadline: Long): Boolean = source.borrow { c ->
        c.prepareStatement("""
            WITH held AS MATERIALIZED (
                SELECT group_id,member_id,lease_until FROM jpgmq.members
                WHERE group_id=? AND member_id=? FOR NO KEY UPDATE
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
            if (remaining <= 0) return false
            it.setLong(3, remaining)
            it.setLong(4, remaining)
            it.executeQuery().use { rows -> rows.next() }
        }
    }
}

internal fun stickyOwners(owners: List<UUID?>, members: List<UUID>): List<UUID?> {
    if (members.isEmpty()) return List(owners.size) { null }
    val ordered = members.sortedBy(UUID::toString)
    val counts = ordered.associateWith { 0 }.toMutableMap()
    owners.forEach { owner -> if (owner != null && owner in counts) counts[owner] = counts.getValue(owner) + 1 }
    val base = owners.size / ordered.size
    val extra = ordered.sortedWith(compareByDescending<UUID> { counts.getValue(it) }.thenBy(UUID::toString))
        .take(owners.size % ordered.size).toSet()
    val remaining = ordered.associateWith { base + if (it in extra) 1 else 0 }.toMutableMap()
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
