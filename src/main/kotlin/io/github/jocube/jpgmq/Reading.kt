package io.github.jocube.jpgmq

import org.postgresql.PGStatement
import java.sql.Connection
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Types

internal data class Cursor(
    var generation: Long,
    var saved: Long,
    var delivered: Long = saved,
    // Empty intervals advance delivered without adding an acknowledgement obligation.
    var lastRecordEnd: Long = saved,
    var fetched: Long = saved,
    var folded: Long = 0,
    var target: Long? = null,
    var skipTo: Long = 0,
    var head: Long = 0,
    var suppressed: Boolean = false,
)

internal class Page {
    val positions = linkedMapOf<TopicPartition, Cursor>()
    val announced = mutableSetOf<TopicPartition>()
    val records = ArrayDeque<ArrayDeque<ConsumerRecord>>()
    var rows = 0
    var charge = 0L
    var expired: ExpiredMessagesException? = null
    var rebalance = false
    var loss: DataLossException? = null
    var hole: String? = null
}

internal fun readPage(
    c: Connection,
    member: Member,
    groupId: String,
    positions: Map<TopicPartition, Cursor>,
    group: ReadGroup,
    limit: Int,
    budget: Int,
): Page? = c.prepareStatement(group.prepared).use { s ->
    if (s.isWrapperFor(PGStatement::class.java)) {
        val pg = s.unwrap(PGStatement::class.java)
        if (pg.prepareThreshold > 1) pg.prepareThreshold = 1
    }
    s.setLong(1, member.group)
    s.setObject(2, member.id)
    val heads = group.topics.isEmpty()
    if (!heads) {
        val size = if (positions.isEmpty()) 0 else group.size
        val generations = LongArray(size) { -1 }
        val offsets = LongArray(size)
        for ((p, cursor) in positions) {
            val index = group.index(p) ?: continue
            generations[index] = cursor.generation
            offsets[index] = if (cursor.suppressed) -1 else cursor.fetched
        }
        s.setObject(3, generations, Types.ARRAY)
        s.setObject(4, offsets, Types.ARRAY)
        s.setInt(5, group.first)
        s.setInt(6, limit)
        s.setInt(7, limit)
        s.setInt(8, budget)
    }
    // pgJDBC sends both commands before Sync. The local settings must run
    // before planning the read and expire with its transaction, even on error.
    if (!s.execute() || !s.moreResults) throw SQLException("Missing poll result.")
    s.resultSet.use { rows ->
        // A standby can be missing even the join. Check the server before
        // interpreting a null retry flag as loss of membership.
        check(rows.next())
        rows.getString(if (heads) 7 else 14)?.let { reason ->
            if (reason == "standby") throw SQLException("Poll requires the primary. Connected to a standby.")
            throw SQLException("Poll requires READ COMMITTED. Found ${reason.uppercase()}.")
        }
        val page = Page()
        page.rebalance = rows.getBoolean(1)
        if (rows.wasNull()) return null
        if (heads) {
            do {
                val number = rows.getInt(2)
                if (rows.wasNull()) continue
                val p = TopicPartition(member.topics.getValue(rows.getLong(6)), number)
                if (rows.getBoolean(10)) page.announced.add(p)
                page.positions[p] = Cursor(rows.getLong(3), rows.getLong(4), head = rows.getLong(5),
                    folded = rows.getLong(8), target = rows.getLong(9).takeUnless { rows.wasNull() })
            } while (rows.next())
        } else {
            val single = if (member.topics.size == 1) group.topics.single() else null
            decodePage(rows, single, member, group, groupId, limit, page)
        }
        page
    }
}

private fun ResultSet.elements(column: Int): Array<*> = getArray(column).array as Array<*>

internal fun ResultSet.decodeLog(
    p: TopicPartition,
    base: Long,
    from: Long,
    last: Long,
    partition: ArrayDeque<ConsumerRecord>,
) {
    val timestamp = getTimestamp(10).toInstant()
    val keys = elements(11)
    val values = elements(12)
    val headers = getArray(13)?.array as Array<*>?
    for (offset in from..last) {
        val i = (offset - base).toInt()
        partition.add(ConsumerRecord(p, offset, timestamp, keys[i] as ByteArray?,
            values[i] as ByteArray?, headers?.get(i) as String?))
    }
}
