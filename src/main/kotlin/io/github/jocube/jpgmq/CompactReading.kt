package io.github.jocube.jpgmq

import java.sql.ResultSet
import java.sql.SQLException
import javax.sql.DataSource

internal fun decodePage(
    rows: ResultSet,
    single: Topic?,
    member: Member,
    topicColumn: Int,
    group: ReadGroup,
    groupId: String,
    limit: Int,
    page: Page,
): Unit = with(rows) {
    var partition: TopicPartition? = null
    var tail = -1L
    var start = 0L
    var stopped = false
    var records: ArrayDeque<ConsumerRecord>? = null
    do {
        val number = getInt(2)
        if (wasNull()) continue
        val topic = single ?: member.topics.getValue(getLong(topicColumn))
        if (partition?.partition != number || partition.topic != topic) {
            val p = TopicPartition(topic, number)
            partition = p
            records = null
            start = getLong(5)
            val cursor = Cursor(getLong(3), getLong(4), fetched = start, head = getLong(6))
            page.positions[p] = cursor
            if (getBoolean(if (single == null) topicColumn + 1 else topicColumn)) {
                page.announced.add(p)
                continue
            }
            if (group.index(p) == null) continue
            if (start > cursor.head) page.loss = DataLossException(groupId, p, start, cursor.head)
            if (topic.compacted) {
                cursor.floor = getLong(16)
                cursor.target = getLong(20).takeUnless { wasNull() }
                cursor.restarts = getLong(21)
                if (limit == 0) continue
                val forgotten = getLong(17)
                val expired = getLong(18)
                if (expired > start || forgotten > maxOf(start, getLong(19))) {
                    page.expired = ExpiredMessagesException(groupId, p, start, maxOf(expired, forgotten))
                    stopped = true
                }
                tail = getLong(22).let { if (wasNull()) -1 else it }
                if (start > tail && start < cursor.floor) {
                    cursor.fetched = cursor.floor
                    cursor.skipTo = cursor.floor
                }
            }
        }
        val slot = getInt(7)
        if (wasNull() || stopped || page.loss != null) continue
        val p = partition
        val cursor = page.positions.getValue(p)
        val base = getLong(8)
        val end = getLong(9)
        val next = cursor.fetched
        if (slot != -1 && (slot == -3 || base > next || slot == -2 && next != cursor.head)) {
            if (topic.compacted) {
                page.hole = "$p missing log offset $next (next row $base, head ${cursor.head})"
                return
            }
            if (page.records.isEmpty()) {
                page.expired = ExpiredMessagesException(groupId, p, next, if (slot == -3) cursor.head else base)
            }
            stopped = true
            continue
        }
        if (slot == -2) continue
        check(end in next until cursor.head) { "Invalid row end $end for $p" }
        val batch = records ?: ArrayDeque<ConsumerRecord>().also { records = it; page.records.add(it) }
        if (slot == -1) {
            check(end < cursor.floor && end <= tail) { "Invalid retained offset $end for $p" }
            batch.add(ConsumerRecord(p, end, getTimestamp(23).toInstant(), getBytes(24),
                getBytes(25), decodeHeaders(getString(26))))
            cursor.fetched = if (end == tail) cursor.floor else end + 1
        } else {
            check(base == next || base < next && next == start) { "Overlapping log rows in $p at $base" }
            decodeLog(p, base, next, end, batch)
            cursor.fetched = end + 1
        }
        page.rows++
        page.charge += getInt(15)
    } while (next())
}

// A TRUNCATE can be visible to an earlier snapshot. Lock every compacted
// log in this read before taking one fresh READ COMMITTED snapshot.
internal fun DataSource.readWithRetry(group: ReadGroup, read: (java.sql.Connection) -> Page?): Page? {
    val page = borrow(read)
    if (page?.hole == null) return page
    return transaction { c ->
        val logs = group.compact.joinToString { "jpgmq.log_${it.id}" }
        c.createStatement().use { it.execute("LOCK TABLE $logs IN ACCESS SHARE MODE") }
        read(c).also { again -> again?.hole?.let { throw SQLException(it) } }
    }
}
