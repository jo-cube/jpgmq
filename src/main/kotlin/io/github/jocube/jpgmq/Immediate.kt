package io.github.jocube.jpgmq

import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.atomic.AtomicInteger

internal class Immediate(
    records: ArrayList<Message>,
    next: AtomicInteger,
    val operation: Telemetry.Publication?,
) : Batch(records.first().topic, records) {
    val routes = records.routes(next)
    // A list larger than half a statement cannot join another of its size.
    val partition = if (accepts(records.size, bytes) && routes.all { it == routes[0] }) TopicPartition(topic, routes[0]) else null
    // Header conversion can still fail on a non-UTF8 server. Isolate that call.
    val shareable = topic.utf8 || records.none { message -> message.headers?.any { it.code > 127 } == true }

    fun join(call: Immediate): Receipt {
        val receipt = Receipt(work, messages.size, call.messages.size)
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

    // Preserve the worker's cleanup errors. Each caller can then add its
    // own suppressed exceptions without changing another caller's result.
    private fun failure(error: Throwable): PublicationException {
        val rejected = error as PublicationException
        return PublicationException(rejected.outcome, rejected.cause!!).also { copy ->
            rejected.suppressed.forEach(copy::addSuppressed)
        }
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
