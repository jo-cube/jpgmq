package jpgmq

import java.sql.Connection
import java.time.Duration
import java.util.concurrent.CancellationException
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

internal data class PollBatch(val records: List<StoredRecord>, val nextOffsets: Map<Int, Long>, val bytes: Long)

// Cursor state belongs to the polling thread; only close is safe from another thread.
internal class PartitionPoller(
    dataSource: DataSource,
    topic: Topic,
    offsets: Map<Int, Long>,
) : AutoCloseable {
    private val reader = PartitionReader(dataSource, topic)
    private val cursors = offsets.toSortedMap()
    private val partitions = cursors.keys.toList()
    private val closed = AtomicBoolean()
    private val wakeup = Semaphore(0)
    private var start = 0

    init {
        require(cursors.isNotEmpty()) { "At least one logical partition is required." }
        require(cursors.all { (partition, offset) -> partition in 0 until topic.config.partitionCount && offset >= 0 }) {
            "Invalid logical partition or offset."
        }
    }

    @JvmSynthetic
    fun poll(limits: ReadLimits = ReadLimits(), wait: Duration = Duration.ZERO): PollBatch {
        require(!wait.isNegative) { "Wait must not be negative." }
        val waitNanos = wait.toNanos()
        val began = System.nanoTime()
        val first = start
        start = (start + 1) % partitions.size
        while (true) {
            checkCancelled()
            val batch = sweep(first, limits, null)
            if (batch.records.isNotEmpty()) return batch
            val remaining = waitNanos - (System.nanoTime() - began)
            if (remaining <= 0) return PollBatch(emptyList(), cursors.toMap(), 0)
            // No connection or transaction survives this wait; no background task is needed.
            wakeup.tryAcquire(minOf(remaining, TimeUnit.MILLISECONDS.toNanos(100)), TimeUnit.NANOSECONDS)
        }
    }

    @JvmSynthetic
    fun poll(connection: Connection, limits: ReadLimits = ReadLimits()): PollBatch {
        checkCancelled()
        val first = start
        start = (start + 1) % partitions.size
        return sweep(first, limits, connection)
    }

    private fun sweep(first: Int, limits: ReadLimits, connection: Connection?): PollBatch {
        val next = cursors.toMutableMap()
        val records = ArrayList<StoredRecord>()
        var bytes = 0L
        for (index in partitions.indices) {
            if (records.size == limits.maxRecords || bytes >= limits.maxBytes) break
            val partition = partitions[(first + index) % partitions.size]
            val remaining = ReadLimits(limits.maxRecords - records.size, limits.maxBytes - bytes)
            val batch = if (connection == null) {
                reader.read(partition, next.getValue(partition), remaining, allowOversized = records.isEmpty())
            } else {
                reader.read(connection, partition, next.getValue(partition), remaining, allowOversized = records.isEmpty())
            }
            records.addAll(batch.records)
            bytes += batch.bytes
            next[partition] = batch.nextOffset
        }
        checkCancelled()
        cursors.putAll(next)
        return PollBatch(records, cursors.toMap(), bytes)
    }

    private fun checkCancelled() {
        if (closed.get()) throw CancellationException("Poller is closed.")
        if (Thread.currentThread().isInterrupted) throw InterruptedException("Poll interrupted.")
    }

    override fun close() {
        closed.set(true)
        wakeup.release()
        reader.close()
    }
}
