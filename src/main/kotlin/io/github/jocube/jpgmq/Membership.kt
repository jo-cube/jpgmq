package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.SQLException
import java.sql.Types
import java.time.Duration
import java.util.UUID
import javax.sql.DataSource

internal data class Member(val group: Long, val topics: Map<Long, Topic>, val id: UUID)

// A lease may expire before a handover, but a different server invalidates
// the incarnation immediately, even if its assignment and offset match.
internal const val currentMember = """
    SELECT group_id,member_id FROM jpgmq.members
    WHERE group_id=? AND member_id=? AND server_started=pg_catalog.pg_postmaster_start_time()
"""

internal class Membership(source: DataSource, private val config: ConsumerConfig, private val topics: List<Topic>) {
    private val lease = minOf(config.sessionTimeout, config.maxPollInterval).toMillis()
    // Half the heartbeat interval leaves room for cancellation and one immediate retry.
    private val renewal = TimedSource(source, minOf(config.requestTimeout, Duration.ofMillis(maxOf(1, lease / 6))))
    private val source = TimedSource(source, config.requestTimeout)

    fun join(previous: Member? = null): Member = source.transaction { c ->
        c.prepareStatement("INSERT INTO jpgmq.groups(name) VALUES (?) ON CONFLICT DO NOTHING").use {
            it.setString(1, config.groupId)
            it.executeUpdate()
        }
        val group = lockGroup(c) ?: throw SQLException("Group ${config.groupId} was deleted during join. Retry poll.", "42704")
        val member = Member(group, topics.associateBy { it.id }, UUID.randomUUID())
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
                INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position,start_floor,start_target,eligible,restarts)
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
                    INSERT INTO jpgmq.assignments(group_id,topic_id,partition_id,position,start_floor,start_target,eligible,restarts)
                    $starts
                """)
            }
        }
        // Pin just the log parents until commit. A head row lock can deadlock
        // list publishers when their UPDATE revisits a tuple after waiting.
        // Send the lock and insert together so even LATEST needs no extra trip.
        val logs = topics.joinToString { "ONLY jpgmq.log_${it.id}" }
        c.prepareStatement("""
            LOCK TABLE $logs IN ACCESS SHARE MODE;
            INSERT INTO jpgmq.members(group_id,member_id,topics,lease_until)
            VALUES (?, ?, ?, pg_catalog.clock_timestamp() + (? OPERATOR(pg_catalog.*) interval '1 millisecond'))
        """).use {
            it.setLong(1, member.group)
            it.setObject(2, member.id)
            it.setObject(3, member.topics.keys.toLongArray(), Types.ARRAY)
            it.setLong(4, lease)
            try {
                it.execute()
            } catch (e: SQLException) {
                if (e.sqlState == "42P01") throw SQLException("A subscribed topic was deleted. Check the subscription.", "42704", e)
                throw e
            }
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
        SELECT id,pg_catalog.current_setting('transaction_isolation') FROM jpgmq.groups WHERE name=?::pg_catalog.text FOR NO KEY UPDATE
    """).use {
        it.setString(1, config.groupId)
        it.executeQuery().use rows@{ r ->
            if (!r.next()) return@rows null
            val level = r.getString(2)
            if (level != "read committed") throw SQLException("Consumer groups require READ COMMITTED. Found ${level.uppercase()}.")
            r.getLong(1)
        }
    }

    private fun balance(c: Connection, group: Long, leaving: Member?, missingStarts: Boolean = false) {
        val scope = "group_id=$group"
        // Take the member locks before testing expiry. A heartbeat may have finished while we waited.
        val stale = "server_started<>pg_catalog.pg_postmaster_start_time()"
        val serverChanged = c.createStatement().use {
            it.executeQuery("""
                SELECT pg_catalog.bool_or($stale) FROM (
                    SELECT server_started FROM jpgmq.members WHERE $scope ORDER BY member_id FOR NO KEY UPDATE
                ) locked
            """).use { rows -> rows.next(); rows.getBoolean(1) }
        }
        c.prepareStatement("DELETE FROM jpgmq.members WHERE $scope AND (member_id=? OR lease_until<=pg_catalog.clock_timestamp() OR $stale)").use {
            it.setObject(1, leaving?.id)
            it.executeUpdate()
        }
        val subscribers = mutableMapOf<Long, MutableList<UUID>>()
        c.createStatement().use {
            it.executeQuery("SELECT member_id,pg_catalog.unnest(topics) FROM jpgmq.members WHERE $scope").use { r ->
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
            WITH wanted(t,p,g) AS MATERIALIZED (SELECT * FROM ROWS FROM (pg_catalog.unnest(?::bigint[]), pg_catalog.unnest(?::int[]), pg_catalog.unnest(?::bigint[]))),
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

    fun heartbeat(member: Member, deadline: Long, stopping: () -> Boolean = { false }): Boolean = renewal.borrow { c ->
        c.prepareStatement("""
            WITH held AS MATERIALIZED (
                SELECT group_id,member_id,lease_until FROM jpgmq.members
                WHERE group_id=? AND member_id=? AND server_started=pg_catalog.pg_postmaster_start_time() FOR NO KEY UPDATE
            )
            UPDATE jpgmq.members m SET lease_until=pg_catalog.statement_timestamp() + (? OPERATOR(pg_catalog.*) interval '1 millisecond')
            FROM held h WHERE (m.group_id,m.member_id)=(h.group_id,h.member_id)
              AND h.lease_until>pg_catalog.clock_timestamp() AND h.lease_until<pg_catalog.statement_timestamp() + (? OPERATOR(pg_catalog.*) interval '1 millisecond')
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
    WITH wanted(t,p,m,n) AS MATERIALIZED (SELECT * FROM ROWS FROM (pg_catalog.unnest(?::bigint[]), pg_catalog.unnest(?::int[]), pg_catalog.unnest(?::pg_catalog.uuid[]), pg_catalog.unnest(?::pg_catalog.uuid[]))),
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
