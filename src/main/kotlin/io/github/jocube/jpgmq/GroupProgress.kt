package io.github.jocube.jpgmq

import java.sql.Connection
import java.time.Instant

internal data class OffsetCommit(val generation: Long, val nextOffset: Long) {
    init {
        require(generation > 0) { "Ownership generation must be positive." }
        require(nextOffset >= 0) { "Next offset must not be negative." }
    }
}

internal class StaleOwnershipException(member: GroupMember) : IllegalStateException(
    "Member ${member.id} has expired or no longer owns the requested partitions/generations in group ${member.groupId}.",
)

// Values returned by writes are staged in the caller's transaction, not yet durably committed.
internal object GroupProgress {
    @JvmSynthetic
    fun reset(connection: Connection, group: String, partitions: Set<Int>, target: InitialOffset): Map<Int, Long> {
        val ordered = partitions.toSortedSet()
        val groupId = ConsumerGroups.lockForReset(connection, group, ordered)
        val requested = connection.createArrayOf("integer", ordered.toTypedArray())
        try {
            val current = lockPositions(connection, groupId, requested)
            check(current.size == ordered.size) { "Incomplete group assignment metadata." }
            // An expired starting position is precisely what reset repairs. Lock floors without
            // validating old progress, then sample all committed targets in one NEW snapshot.
            ReplayFloors.forGroup(connection, groupId, current.mapValues { null })
            val positions = connection.prepareStatement("""
                SELECT a.partition_id, f.next_offset, p.next_offset FROM jpgmq.group_assignments a
                JOIN jpgmq.replay_floors f USING (topic_id, partition_id)
                JOIN jpgmq.partition_offsets p USING (topic_id, partition_id)
                WHERE a.group_id = ? AND a.partition_id = ANY (?) ORDER BY a.partition_id
            """.trimIndent()).use { statement ->
                statement.setLong(1, groupId)
                statement.setArray(2, requested)
                statement.executeQuery().use { rows -> buildMap {
                    while (rows.next()) {
                        val floor = rows.getLong(2)
                        val end = rows.getLong(3)
                        check(floor in 0..end) { "Replay floor exceeds the committed partition end." }
                        put(rows.getInt(1), if (target == InitialOffset.EARLIEST) floor else end)
                    }
                    check(size == ordered.size) { "Incomplete reset target metadata." }
                } }
            }
            val values = connection.createArrayOf("bigint", ordered.map(positions::getValue).toTypedArray())
            try {
                connection.prepareStatement("""
                    UPDATE jpgmq.group_assignments a
                    SET next_offset = requested.next_offset, member_id = NULL, bootstrap_target = NULL, bootstrap_complete = false,
                        bootstrap_valid_until = NULL,
                        bootstrap_deletion_offset = NULL,
                        generation = CASE WHEN a.member_id IS NULL THEN a.generation ELSE a.generation + 1 END
                    FROM unnest(?::integer[], ?::bigint[]) AS requested(partition_id, next_offset)
                    WHERE a.group_id = ? AND a.partition_id = requested.partition_id
                """.trimIndent()).use { statement ->
                    statement.setArray(1, requested)
                    statement.setArray(2, values)
                    statement.setLong(3, groupId)
                    check(statement.executeUpdate() == ordered.size) { "Incomplete offset reset; roll back the transaction." }
                }
            } finally {
                values.free()
            }
            return positions
        } finally {
            requested.free()
        }
    }

    // Caller creates the group before joining. No live owner may be reset.
    @JvmSynthetic
    fun beginBootstrap(connection: Connection, group: ConsumerGroup) {
        require(!connection.autoCommit) { "Bootstrap requires a caller-managed transaction." }
        require(group.topic.config.compacted) { "Bootstrap requires a compacted topic." }
        // Same controller as claim/publication. Previously prepared jobs end no later
        // than the heads sampled AFTER this lock; new jobs see the committed cap.
        connection.prepareStatement("SELECT job_id FROM jpgmq.compaction_state WHERE topic_id=? FOR UPDATE").use { statement ->
            statement.setLong(1, group.topic.id)
            statement.executeQuery().use { rows -> check(rows.next()) { "Missing compaction controller." } }
        }
        // Controller BEFORE assignment rows, also used by expiration. Normal progress
        // operations never acquire the controller, so they cannot invert this order.
        val positions = reset(connection, group.config.name, (0 until group.topic.config.partitionCount).toSet(), InitialOffset.EARLIEST)
        check(positions.values.all { it == 0L }) { "Bootstrap requires a zero physical replay floor." }
        connection.prepareStatement("""
            UPDATE jpgmq.group_assignments a SET bootstrap_target=p.next_offset, bootstrap_complete=false,
                bootstrap_valid_until=clock_timestamp()+?*interval '1 millisecond', bootstrap_deletion_offset=f.deletion_offset
            FROM jpgmq.partition_offsets p, jpgmq.replay_floors f
            WHERE a.group_id=? AND p.topic_id=a.topic_id AND p.partition_id=a.partition_id
              AND f.topic_id=p.topic_id AND f.partition_id=p.partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1, BootstrapValidity.MILLIS)
            statement.setLong(2, group.id)
            check(statement.executeUpdate() == group.topic.config.partitionCount)
        }
    }

    @JvmSynthetic
    fun bootstrapProgress(connection: Connection, groupId: Long): Map<Int, BootstrapProgress> =
        connection.prepareStatement("""
            SELECT partition_id,bootstrap_target,bootstrap_complete,
                CASE WHEN bootstrap_valid_until>clock_timestamp() THEN bootstrap_valid_until END
            FROM jpgmq.group_assignments WHERE group_id=? AND bootstrap_target IS NOT NULL ORDER BY partition_id
        """.trimIndent()).use { statement ->
            statement.setLong(1, groupId)
            statement.executeQuery().use { rows -> buildMap {
                while (rows.next()) put(rows.getInt(1), BootstrapProgress(rows.getLong(2), rows.getBoolean(3), rows.getTimestamp(4)?.toInstant()))
            } }
        }

    @JvmSynthetic
    fun initialize(connection: Connection, member: GroupMember, generations: Map<Int, Long>): Map<Int, Long> {
        if (!ConsumerGroups.lockOwnership(connection, member, generations)) throw StaleOwnershipException(member)
        val partitions = connection.createArrayOf("integer", generations.keys.sorted().toTypedArray())
        try {
            val pending = mutableSetOf<Int>()
            val positions = lockPositions(connection, member.groupId, partitions, pending)
            if (pending.isNotEmpty()) BootstrapValidity.requireValid(connection, member.groupId, partitions)
            ReplayFloors.forGroup(connection, member.groupId, positions)
            val missing = positions.values.count { it == null }
            if (missing > 0) {
                // This statement starts AFTER all progress locks are acquired. It reads committed
                // counters without locking publishers, and samples every requested end in one snapshot.
                connection.prepareStatement("""
                    UPDATE jpgmq.group_assignments a
                    SET next_offset = CASE g.initial_offset WHEN 'EARLIEST' THEN f.next_offset ELSE p.next_offset END
                    FROM jpgmq.consumer_groups g, jpgmq.partition_offsets p, jpgmq.replay_floors f
                    WHERE a.group_id = ? AND a.partition_id = ANY (?) AND a.next_offset IS NULL
                      AND g.id = a.group_id AND p.topic_id = a.topic_id AND p.partition_id = a.partition_id
                      AND f.topic_id = p.topic_id AND f.partition_id = p.partition_id
                    RETURNING a.partition_id, a.next_offset
                """.trimIndent()).use { statement ->
                    statement.setLong(1, member.groupId)
                    statement.setArray(2, partitions)
                    statement.executeQuery().use { rows ->
                        var initialized = 0
                        while (rows.next()) {
                            positions[rows.getInt(1)] = rows.getLong(2)
                            initialized++
                        }
                        check(initialized == missing) { "Incomplete progress initialization; roll back the transaction." }
                    }
                }
            }
            return positions.mapValues { checkNotNull(it.value) }
        } finally {
            partitions.free()
        }
    }

    // Caller already holds the group ownership fence for these partitions.
    @JvmSynthetic
    fun validateBootstrap(connection: Connection, groupId: Long, partitions: Set<Int>) {
        if (partitions.isEmpty()) return
        val requested = connection.createArrayOf("integer", partitions.sorted().toTypedArray())
        try {
            val pending = mutableSetOf<Int>()
            lockPositions(connection, groupId, requested, pending)
            if (pending.isNotEmpty()) BootstrapValidity.requireValid(connection, groupId, requested)
        } finally { requested.free() }
    }

    @JvmSynthetic
    fun renewBootstrap(connection: Connection, member: GroupMember, generations: Map<Int, Long>): Map<Int, Instant> {
        if (generations.isEmpty()) return emptyMap()
        if (!ConsumerGroups.lockOwnership(connection, member, generations)) throw StaleOwnershipException(member)
        val requested = connection.createArrayOf("integer", generations.keys.sorted().toTypedArray())
        try {
            val pending = mutableSetOf<Int>()
            lockPositions(connection, member.groupId, requested, pending)
            if (pending.isEmpty()) return emptyMap()
            BootstrapValidity.requireValid(connection, member.groupId, requested)
            val renewed = connection.prepareStatement("""
                UPDATE jpgmq.group_assignments SET
                    bootstrap_valid_until=greatest(bootstrap_valid_until,clock_timestamp()+?*interval '1 millisecond')
                WHERE group_id=? AND partition_id=ANY (?) AND bootstrap_target IS NOT NULL
                  AND NOT bootstrap_complete AND bootstrap_valid_until>clock_timestamp()
                RETURNING partition_id,bootstrap_valid_until
            """.trimIndent()).use { statement ->
                statement.setLong(1, BootstrapValidity.MILLIS)
                statement.setLong(2, member.groupId)
                statement.setArray(3, requested)
                statement.executeQuery().use { rows -> buildMap {
                    while (rows.next()) put(rows.getInt(1), rows.getTimestamp(2).toInstant())
                } }
            }
            // Crossing a deadline between validation and UPDATE must roll back ALL renewals.
            if (renewed.size != pending.size) {
                val name = connection.prepareStatement("SELECT name FROM jpgmq.consumer_groups WHERE id=?").use { statement ->
                    statement.setLong(1, member.groupId)
                    statement.executeQuery().use { rows -> check(rows.next()); rows.getString(1) }
                }
                throw BootstrapExpiredException(name, pending - renewed.keys)
            }
            return renewed
        } finally { requested.free() }
    }

    // Inspection only: absent entries are uninitialized, and this read does not validate ownership.
    @JvmSynthetic
    fun read(connection: Connection, group: ConsumerGroup, partitions: Set<Int>): Map<Int, Long> {
        require(!connection.autoCommit) { "Progress reads require a caller-managed transaction (autoCommit=false)." }
        require(partitions.all { it in 0 until group.topic.config.partitionCount }) { "Invalid logical partition." }
        if (partitions.isEmpty()) return emptyMap()
        val requested = connection.createArrayOf("integer", partitions.toTypedArray())
        try {
            return connection.prepareStatement("""
                SELECT partition_id, next_offset FROM jpgmq.group_assignments
                WHERE group_id = ? AND partition_id = ANY (?) AND next_offset IS NOT NULL ORDER BY partition_id
            """.trimIndent()).use { statement ->
                statement.setLong(1, group.id)
                statement.setArray(2, requested)
                statement.executeQuery().use { rows -> buildMap {
                    while (rows.next()) put(rows.getInt(1), rows.getLong(2))
                } }
            }
        } finally {
            requested.free()
        }
    }

    // Returns the number of advanced partitions; zero is an authorized, unchanged commit request.
    @JvmSynthetic
    fun commit(connection: Connection, member: GroupMember, offsets: Map<Int, OffsetCommit>, completions: Set<Int> = emptySet()): Int {
        require(offsets.keys.containsAll(completions)) { "Bootstrap completions must belong to this commit." }
        val ordered = offsets.toSortedMap()
        if (!ConsumerGroups.lockOwnership(connection, member, ordered.mapValues { it.value.generation })) {
            throw StaleOwnershipException(member)
        }
        val partitions = connection.createArrayOf("integer", ordered.keys.toTypedArray())
        try {
            val pending = mutableSetOf<Int>()
            val positions = lockPositions(connection, member.groupId, partitions, pending)
            check(positions.values.all { it != null }) { "Initialize every requested partition before committing progress." }
            if (pending.isNotEmpty()) BootstrapValidity.requireValid(connection, member.groupId, partitions)
            ReplayFloors.forGroup(connection, member.groupId, positions)
            // A fresh snapshot after lock waits avoids mixing a new progress row with an old end.
            val ends = connection.prepareStatement("""
                SELECT a.partition_id, p.next_offset, a.bootstrap_target, a.bootstrap_complete
                FROM jpgmq.group_assignments a
                JOIN jpgmq.partition_offsets p USING (topic_id, partition_id)
                WHERE a.group_id = ? AND a.partition_id = ANY (?)
            """.trimIndent()).use { statement ->
                statement.setLong(1, member.groupId)
                statement.setArray(2, partitions)
                statement.executeQuery().use { rows -> buildMap {
                    while (rows.next()) {
                        val end = rows.getLong(2)
                        val target = rows.getLong(3)
                        val missingTarget = rows.wasNull()
                        val complete = rows.getBoolean(4)
                        put(rows.getInt(1), Triple(end, if (missingTarget) null else target, complete))
                    }
                } }
            }
            for ((partition, request) in ordered) {
                val current = checkNotNull(positions.getValue(partition))
                val (end, target, complete) = ends.getValue(partition)
                if (target != null && !complete) {
                    require(request.nextOffset <= target) { "Bootstrap cannot advance beyond its target." }
                    require(request.nextOffset != target || partition in completions) { "Bootstrap completion requires a bounded delivery proof." }
                }
                if (partition in completions) require(target != null && request.nextOffset == target) { "Invalid bootstrap completion boundary." }
                require(request.nextOffset in current..end) {
                    "Partition $partition next offset ${request.nextOffset} must be between durable position $current and committed end $end."
                }
            }
            val changed = ordered.count { (partition, request) -> positions.getValue(partition) != request.nextOffset }
            if (changed == 0 && completions.isEmpty()) return 0
            val values = connection.createArrayOf("bigint", ordered.values.map { it.nextOffset }.toTypedArray())
            try {
                if (completions.isEmpty()) {
                    connection.prepareStatement(commitProgressSql).use { statement ->
                        statement.setArray(1, partitions)
                        statement.setArray(2, values)
                        statement.setLong(3, member.groupId)
                        check(statement.executeUpdate() == changed) { "Incomplete progress update; roll back the transaction." }
                    }
                } else {
                    val finished = connection.createArrayOf("integer", completions.sorted().toTypedArray())
                    try {
                        connection.prepareStatement("""
                            UPDATE jpgmq.group_assignments a SET next_offset=r.next_offset,
                                bootstrap_complete=a.bootstrap_complete OR a.partition_id=ANY (?),
                                bootstrap_valid_until=CASE WHEN a.partition_id=ANY (?) THEN NULL ELSE a.bootstrap_valid_until END,
                                bootstrap_deletion_offset=CASE WHEN a.partition_id=ANY (?) THEN NULL ELSE a.bootstrap_deletion_offset END
                            FROM unnest(?::integer[],?::bigint[]) r(partition_id,next_offset)
                            WHERE a.group_id=? AND a.partition_id=r.partition_id
                        """.trimIndent()).use { statement ->
                            statement.setArray(1, finished)
                            statement.setArray(2, finished)
                            statement.setArray(3, finished)
                            statement.setArray(4, partitions)
                            statement.setArray(5, values)
                            statement.setLong(6, member.groupId)
                            check(statement.executeUpdate() == ordered.size) { "Incomplete bootstrap commit; roll back the transaction." }
                        }
                    } finally { finished.free() }
                }
            } finally {
                values.free()
            }
            return changed
        } finally {
            partitions.free()
        }
    }

    private fun lockPositions(connection: Connection, groupId: Long, partitions: java.sql.Array, pending: MutableSet<Int>? = null): MutableMap<Int, Long?> =
        connection.prepareStatement("""
            SELECT partition_id, next_offset, bootstrap_target IS NOT NULL AND NOT bootstrap_complete FROM jpgmq.group_assignments
            WHERE group_id = ? AND partition_id = ANY (?) ORDER BY partition_id FOR NO KEY UPDATE
        """.trimIndent()).use { statement ->
            statement.setLong(1, groupId)
            statement.setArray(2, partitions)
            statement.executeQuery().use { rows -> buildMap<Int, Long?> {
                while (rows.next()) {
                    val partition = rows.getInt(1)
                    val offset = rows.getLong(2)
                    put(partition, if (rows.wasNull()) null else offset)
                    if (rows.getBoolean(3)) pending?.add(partition)
                }
            }.toMutableMap() }
        }
}

internal val commitProgressSql: String = """
    UPDATE jpgmq.group_assignments a SET next_offset = requested.next_offset
    FROM unnest(?::integer[], ?::bigint[]) AS requested(partition_id, next_offset)
    WHERE a.group_id = ? AND a.partition_id = requested.partition_id
      AND a.next_offset IS DISTINCT FROM requested.next_offset
""".trimIndent()
