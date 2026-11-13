package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.Types
import java.time.Duration
import java.time.Instant
import java.util.UUID

// Membership changes and ownership locks require short READ COMMITTED transactions.
// No operation commits or closes the caller's connection.
internal object ConsumerGroups {
    @JvmSynthetic
    fun create(connection: Connection, topic: Topic, config: GroupConfig): ConsumerGroup {
        requireTransaction(connection)
        connection.prepareStatement("SELECT current_setting('transaction_isolation'), jpgmq.bound_group_transaction(?)").use { statement ->
            statement.setLong(1, config.lease.toMillis())
            statement.executeQuery().use { rows ->
                check(rows.next())
                require(rows.getString(1) == "read committed") { "Group creation requires READ COMMITTED isolation." }
            }
        }
        val id = connection.prepareStatement("""
            INSERT INTO jpgmq.consumer_groups(name, topic_id, initial_offset, lease_millis)
            VALUES (?, ?, ?, ?) ON CONFLICT (name) DO NOTHING RETURNING id
        """.trimIndent()).use { statement ->
            statement.setString(1, config.name)
            statement.setLong(2, topic.id)
            statement.setString(3, config.initialOffset.name)
            statement.setLong(4, config.lease.toMillis())
            statement.executeQuery().use { rows -> if (rows.next()) rows.getLong(1) else null }
        }
        if (id != null) {
            connection.prepareStatement("""
                INSERT INTO jpgmq.group_assignments(group_id, topic_id, partition_id)
                SELECT ?, topic_id, partition_id FROM jpgmq.partition_offsets WHERE topic_id = ?
            """.trimIndent()).use { statement ->
                statement.setLong(1, id)
                statement.setLong(2, topic.id)
                check(statement.executeUpdate() == topic.config.partitionCount) { "Incomplete topic partition metadata." }
            }
            return ConsumerGroup(id, topic, config)
        }
        // Separate statement sees a concurrent winning insertion after ON CONFLICT waits.
        return connection.prepareStatement("""
            SELECT id, topic_id, initial_offset, lease_millis FROM jpgmq.consumer_groups WHERE name = ?
        """.trimIndent()).use { statement ->
            statement.setString(1, config.name)
            statement.executeQuery().use { rows ->
                check(rows.next()) { "Group is not visible; retry the transaction." }
                val existing = GroupConfig(config.name, InitialOffset.valueOf(rows.getString(3)), Duration.ofMillis(rows.getLong(4)))
                require(rows.getLong(2) == topic.id && existing == config) {
                    "Group '${config.name}' already exists with a different topic or configuration."
                }
                ConsumerGroup(rows.getLong(1), topic, existing)
            }
        }
    }

    @JvmSynthetic
    fun join(connection: Connection, group: ConsumerGroup): GroupMember = Telemetry.measure("join", group.topic, group.config.name) {
        joinMember(connection, group)
    }

    private fun joinMember(connection: Connection, group: ConsumerGroup): GroupMember {
        requireTransaction(connection)
        val partitions = lockGroup(connection, group.id)
        val members = lockMembers(connection, group.id)
        val added = connection.prepareStatement("""
            INSERT INTO jpgmq.group_members(group_id, lease_until)
            SELECT id, clock_timestamp() + lease_millis * interval '1 millisecond'
            FROM jpgmq.consumer_groups WHERE id = ? RETURNING member_id, lease_until
        """.trimIndent()).use { statement ->
            statement.setLong(1, group.id)
            statement.executeQuery().use { rows ->
                check(rows.next())
                MemberLease(rows.getObject(1, UUID::class.java), rows.getTimestamp(2).toInstant())
            }
        }
        rebalance(connection, group.id, partitions, members + added)
        return GroupMember(group.id, added.id)
    }

    @JvmSynthetic
    fun heartbeat(connection: Connection, member: GroupMember): Instant? {
        requireTransaction(connection)
        return connection.prepareStatement(heartbeatSql).use { statement ->
            statement.setLong(1, member.groupId)
            statement.setObject(2, member.id)
            statement.executeQuery().use { rows -> if (rows.next()) rows.getTimestamp(1).toInstant() else null }
        }
    }

    @JvmSynthetic
    fun reconcile(connection: Connection, group: ConsumerGroup) {
        Telemetry.measure("reconcile", group.topic, group.config.name) {
            requireTransaction(connection)
            val partitions = lockGroup(connection, group.id)
            rebalance(connection, group.id, partitions, lockMembers(connection, group.id))
        }
    }

    @JvmSynthetic
    fun leave(connection: Connection, member: GroupMember): Boolean = Telemetry.measure("leave") {
        leaveMember(connection, member)
    }

    private fun leaveMember(connection: Connection, member: GroupMember): Boolean {
        requireTransaction(connection)
        val partitions = lockGroup(connection, member.groupId)
        val members = lockMembers(connection, member.groupId)
        rebalance(connection, member.groupId, partitions, members, member.id)
        return members.any { it.id == member.id }
    }

    @JvmSynthetic
    fun lockForReset(connection: Connection, name: String, partitions: Set<Int>): Long {
        requireTransaction(connection)
        require(name.isNotBlank() && partitions.isNotEmpty() && partitions.all { it >= 0 }) {
            "Reset requires a group name and nonempty, nonnegative logical partitions."
        }
        val groupId = connection.prepareStatement("""
            SELECT g.id, t.partition_count, current_setting('transaction_isolation'), jpgmq.bound_group_transaction(g.lease_millis)
            FROM jpgmq.consumer_groups g JOIN jpgmq.topics t ON t.id = g.topic_id
            WHERE g.name = ? FOR NO KEY UPDATE OF g
        """.trimIndent()).use { statement ->
            statement.setString(1, name)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Unknown consumer group: '$name'." }
                require(rows.getString(3) == "read committed") { "Offset reset requires READ COMMITTED isolation." }
                require(partitions.all { it < rows.getInt(2) }) { "Invalid logical partition for group '$name'." }
                rows.getLong(1)
            }
        }
        val requested = connection.createArrayOf("integer", partitions.sorted().toTypedArray())
        try {
            // Same group -> UUID-ordered member locking as rebalance. Heartbeats cannot
            // change the selected owners' leases while the next statement classifies them.
            connection.prepareStatement("""
                SELECT m.member_id FROM jpgmq.group_members m WHERE m.group_id = ? AND m.member_id IN (
                    SELECT member_id FROM jpgmq.group_assignments WHERE group_id = ? AND partition_id = ANY (?)
                ) ORDER BY m.member_id FOR UPDATE
            """.trimIndent()).use { statement ->
                statement.setLong(1, groupId)
                statement.setLong(2, groupId)
                statement.setArray(3, requested)
                statement.executeQuery().use { rows -> while (rows.next()) { } }
            }
            val active = connection.prepareStatement("""
                SELECT a.partition_id FROM jpgmq.group_assignments a JOIN jpgmq.group_members m USING (group_id, member_id)
                WHERE a.group_id = ? AND a.partition_id = ANY (?) AND m.lease_until > clock_timestamp()
                ORDER BY a.partition_id
            """.trimIndent()).use { statement ->
                statement.setLong(1, groupId)
                statement.setArray(2, requested)
                statement.executeQuery().use { rows -> buildList { while (rows.next()) add(rows.getInt(1)) } }
            }
            check(active.isEmpty()) { "Group '$name' partitions $active still have active owners; stop those consumers or wait for lease expiry before resetting." }
        } finally {
            requested.free()
        }
        return groupId
    }

    // Inspection is a snapshot, not an authority check; returned generations may already be stale.
    @JvmSynthetic
    fun assignments(connection: Connection, group: ConsumerGroup): List<PartitionOwnership> {
        requireTransaction(connection)
        return connection.prepareStatement("""
            SELECT a.partition_id, a.member_id, a.generation FROM jpgmq.group_assignments a
            JOIN jpgmq.group_members m USING (group_id, member_id)
            WHERE a.group_id = ? AND m.lease_until > statement_timestamp()
            ORDER BY a.partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1, group.id)
            statement.executeQuery().use { rows -> buildList {
                while (rows.next()) add(PartitionOwnership(rows.getInt(1), rows.getObject(2, UUID::class.java), rows.getLong(3)))
            } }
        }
    }

    // The same shared group fence used by lockOwnership, with current assignment discovery.
    // NULL means no live membership; an empty map means a live member with no partitions.
    @JvmSynthetic
    fun lockAssignments(connection: Connection, member: GroupMember): Map<Int, Long>? {
        requireTransaction(connection)
        lockGroup(connection, member.groupId, shared = true)
        return connection.prepareStatement("""
            SELECT a.partition_id, a.generation FROM jpgmq.group_members m
            LEFT JOIN jpgmq.group_assignments a USING (group_id, member_id)
            WHERE m.group_id = ? AND m.member_id = ? AND m.lease_until > clock_timestamp()
            ORDER BY a.partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1, member.groupId)
            statement.setObject(2, member.id)
            statement.executeQuery().use { rows ->
                if (!rows.next()) null else buildMap {
                    do {
                        val partition = rows.getInt(1)
                        if (!rows.wasNull()) put(partition, rows.getLong(2))
                    } while (rows.next())
                }
            }
        }
    }

    // A successful check pins ownership until this transaction ends, including if the lease expires.
    // Reassignment waits on the group lock. Never execute application processing while holding it.
    @JvmSynthetic
    fun lockOwnership(connection: Connection, member: GroupMember, generations: Map<Int, Long>): Boolean {
        requireTransaction(connection)
        require(generations.isNotEmpty() && generations.all { (partition, generation) -> partition >= 0 && generation > 0 }) {
            "Expected nonempty partition/generation pairs with nonnegative partitions and positive generations."
        }
        lockGroup(connection, member.groupId, shared = true)
        val partitions = connection.createArrayOf("integer", generations.keys.toTypedArray())
        try {
            return connection.prepareStatement("""
                SELECT a.partition_id, a.generation FROM jpgmq.group_assignments a
                JOIN jpgmq.group_members m USING (group_id, member_id)
                WHERE a.group_id = ? AND a.member_id = ? AND a.partition_id = ANY (?)
                  AND m.lease_until > clock_timestamp()
            """.trimIndent()).use { statement ->
                statement.setLong(1, member.groupId)
                statement.setObject(2, member.id)
                statement.setArray(3, partitions)
                statement.executeQuery().use { rows ->
                    var valid = true
                    var count = 0
                    while (rows.next()) {
                        valid = valid && generations[rows.getInt(1)] == rows.getLong(2)
                        count++
                    }
                    valid && count == generations.size
                }
            }
        } finally {
            partitions.free()
        }
    }

    private fun lockGroup(connection: Connection, id: Long, shared: Boolean = false): Int =
        connection.prepareStatement("""
            SELECT t.partition_count, current_setting('transaction_isolation'), jpgmq.bound_group_transaction(g.lease_millis)
            FROM jpgmq.consumer_groups g JOIN jpgmq.topics t ON t.id = g.topic_id
            WHERE g.id = ? FOR ${if (shared) "SHARE" else "NO KEY UPDATE"} OF g
        """.trimIndent()).use { statement ->
            statement.setLong(1, id)
            statement.executeQuery().use { rows ->
                require(rows.next()) { "Unknown consumer group: $id." }
                require(rows.getString(2) == "read committed") { "Group coordination requires READ COMMITTED isolation." }
                rows.getInt(1)
            }
        }

    private fun lockMembers(connection: Connection, groupId: Long): List<MemberLease> =
        connection.prepareStatement("""
            SELECT member_id, lease_until FROM jpgmq.group_members WHERE group_id = ? ORDER BY member_id FOR UPDATE
        """.trimIndent()).use { statement ->
            statement.setLong(1, groupId)
            statement.executeQuery().use { rows -> buildList {
                while (rows.next()) add(MemberLease(rows.getObject(1, UUID::class.java), rows.getTimestamp(2).toInstant()))
            } }
        }

    private fun rebalance(connection: Connection, groupId: Long, partitions: Int, members: List<MemberLease>, leaving: UUID? = null) {
        Telemetry.measure("rebalance") { rebalanceAssignments(connection, groupId, partitions, members, leaving) }
    }

    private fun rebalanceAssignments(connection: Connection, groupId: Long, partitions: Int, members: List<MemberLease>, leaving: UUID?) {
        // Read time only after acquiring every member lock; heartbeats cannot race expiry classification.
        val now = connection.createStatement().use { statement ->
            statement.executeQuery("SELECT clock_timestamp()").use { rows -> check(rows.next()); rows.getTimestamp(1).toInstant() }
        }
        val active = members.filter { it.until > now && it.id != leaving }.map { it.id }
        val owners = connection.prepareStatement("""
            SELECT partition_id, member_id FROM jpgmq.group_assignments WHERE group_id = ? ORDER BY partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1, groupId)
            statement.executeQuery().use { rows -> buildList<UUID?> {
                while (rows.next()) {
                    check(rows.getInt(1) == size) { "Incomplete group assignment metadata." }
                    add(rows.getObject(2, UUID::class.java))
                }
            } }
        }
        check(owners.size == partitions) { "Incomplete group assignment metadata." }
        val next = stickyOwners(owners, active)
        val changed = owners.indices.filter { owners[it] != next[it] }
        if (changed.isNotEmpty()) transfer(connection, groupId, changed, next)
        Telemetry.assignments(next.count { it != null }, changed.size)
        if (members.any { it.until <= now || it.id == leaving }) {
            connection.prepareStatement("""
                DELETE FROM jpgmq.group_members WHERE group_id = ? AND (lease_until <= ? OR member_id = ?)
            """.trimIndent()).use { statement ->
                statement.setLong(1, groupId)
                statement.setTimestamp(2, java.sql.Timestamp.from(now))
                statement.setObject(3, leaving, Types.OTHER)
                statement.executeUpdate()
            }
        }
    }

    private fun transfer(connection: Connection, groupId: Long, changed: List<Int>, owners: List<UUID?>) {
        val partitions = connection.createArrayOf("integer", changed.toTypedArray())
        try {
            val members = connection.createArrayOf("uuid", changed.map { owners[it] }.toTypedArray())
            try {
                connection.prepareStatement("""
                    UPDATE jpgmq.group_assignments a SET member_id = changed.member_id, generation = a.generation + 1
                    FROM unnest(?::integer[], ?::uuid[]) AS changed(partition_id, member_id)
                    WHERE a.group_id = ? AND a.partition_id = changed.partition_id
                """.trimIndent()).use { statement ->
                    statement.setArray(1, partitions)
                    statement.setArray(2, members)
                    statement.setLong(3, groupId)
                    check(statement.executeUpdate() == changed.size) { "Incomplete ownership transfer." }
                }
            } finally {
                members.free()
            }
        } finally {
            partitions.free()
        }
    }

    private fun requireTransaction(connection: Connection) {
        require(!connection.autoCommit) {
            "Group coordination requires a caller-managed transaction (autoCommit=false)."
        }
    }

    private data class MemberLease(val id: UUID, val until: Instant)
}

// Lock without a time predicate first. A WHERE predicate evaluated before a lock wait can become stale.
internal val heartbeatSql: String = """
    WITH locked AS MATERIALIZED (
        SELECT group_id, member_id, lease_until FROM jpgmq.group_members
        WHERE group_id = ? AND member_id = ? FOR NO KEY UPDATE
    ), bounded AS MATERIALIZED (
        SELECT locked.*, g.lease_millis, jpgmq.bound_group_transaction(g.lease_millis)
        FROM locked JOIN jpgmq.consumer_groups g ON g.id = locked.group_id
    )
    UPDATE jpgmq.group_members m
    SET lease_until = clock_timestamp() + bounded.lease_millis * interval '1 millisecond'
    FROM bounded
    WHERE m.group_id = bounded.group_id AND m.member_id = bounded.member_id
      AND bounded.lease_until > clock_timestamp()
    RETURNING m.lease_until
""".trimIndent()
