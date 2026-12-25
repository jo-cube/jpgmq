package io.github.jocube.jpgmq

import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.atomic.AtomicInteger

internal class Immediate(
    records: ArrayList<Message>,
    next: AtomicInteger,
    val operation: Telemetry.Publication?,
) : Batch(records.first().topic, records) {
    var sticky: Int? = null
        private set
    val partitions = mutableSetOf<TopicPartition>()
    private val shareable = topic.utf8 || records.none { message -> message.headers?.any { it.code > 127 } == true }

    init {
        var previous = -1
        for (message in records) {
            val partition = message.partition ?: sticky
                ?: Math.floorMod(next.getAndIncrement(), topic.config.partitions).also { sticky = it }
            if (partition != previous) partitions.add(TopicPartition(topic, partition))
            previous = partition
            bytes += message.bytes
        }
    }

    // Never widen the lock set. On a non-UTF8 server an otherwise valid
    // header may fail character conversion, so keep that call on its own.
    fun canJoin(call: Immediate): Boolean = shareable && call.shareable &&
        (sticky == null || call.sticky == null || sticky == call.sticky) && accepts(call.messages.size, call.bytes)

    fun join(call: Immediate): Receipt {
        val receipt = Receipt(work, messages.size, call.messages.size)
        if (sticky == null) sticky = call.sticky
        if (call.messages.size == 1) messages.add(call.messages.first()) else messages.addAll(call.messages)
        bytes += call.bytes
        return receipt
    }
}

// Return only this call's offsets. A mutable subList would expose the other
// callers' result to structural changes and retain it after they leave.
internal class Receipt(private val work: Work, private val start: Int, private val size: Int) {
    private fun own(all: List<PublishedRecord>) = when {
        size == all.size -> all
        size == 1 -> listOf(all[start])
        else -> all.subList(start, start + size).toList()
    }

    // A caller may add suppressed exceptions while unwinding. Only the
    // underlying cause of a failed statement belongs to all its callers.
    private fun failure(error: Throwable): PublicationException {
        val rejected = error as PublicationException
        return PublicationException(rejected.outcome, rejected.cause!!)
    }

    fun await(operation: Telemetry.Publication?): List<PublishedRecord> = try {
        own(work.result.get())
    } catch (_: InterruptedException) {
        if (operation != null) work.result.whenComplete { _, failure -> operation.finish(failure) }
        val pending = work.result.handle { records, error ->
            if (error != null) throw failure(error)
            own(records)
        }
        throw PublishInterruptedException(object : Future<List<PublishedRecord>> by pending {
            override fun cancel(mayInterruptIfRunning: Boolean) = false
        })
    } catch (error: ExecutionException) {
        throw failure(error.cause!!)
    }
}
