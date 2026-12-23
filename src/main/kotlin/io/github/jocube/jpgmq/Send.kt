package io.github.jocube.jpgmq

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit

public data class PublisherConfig(
    public val linger: Duration = Duration.ofMillis(5),
    public val bufferMemory: Long = 32L * MIB,
    public val maxBlock: Duration = Duration.ofMinutes(1),
    public val batchSize: Int = 16 * 1024,
) {
    init {
        require(bufferMemory > 0 && batchSize in 1..MAX_CALL_BYTES)
        require(linger.toNanos() >= 0 && maxBlock.toNanos() >= 0)
    }
}

/** A read-only view of one position in a shared, irrevocable batch. */
public class SendFuture internal constructor(
    private val result: CompletableFuture<List<PublishedRecord>>,
    private val index: Int,
) : Future<PublishedRecord> {
    public override fun cancel(mayInterruptIfRunning: Boolean): Boolean = false
    public override fun isCancelled(): Boolean = false
    public override fun isDone(): Boolean = result.isDone
    public override fun get(): PublishedRecord = result.get()[index]
    public override fun get(timeout: Long, unit: TimeUnit): PublishedRecord = result.get(timeout, unit)[index]

    /** Each observer gets an independent stage. Even a blocking inline continuation cannot hold up another observer. */
    public fun toCompletableFuture(): CompletableFuture<PublishedRecord> {
        val observer = CompletableFuture<PublishedRecord>()
        result.whenCompleteAsync({ records, failure ->
            if (failure != null) observer.completeExceptionally(failure)
            else observer.complete(records[index])
        }, { task -> Thread.startVirtualThread(task) })
        return observer
    }
}

internal class Batch(val number: Long, val started: Long = System.nanoTime()) {
    val work = Work()
    val messages = ArrayList<Message>()
    var bytes = 0L
    var sealed = false

    fun accepts(message: Message, size: Int): Boolean =
        !sealed && messages.first().topic == message.topic && bytes + message.charge <= size

    fun add(message: Message, size: Int): SendFuture {
        messages.add(message)
        bytes += message.charge
        sealed = messages.size == 500 || bytes >= size
        return SendFuture(work.result, messages.lastIndex)
    }
}

// Charge even empty records, bounding both memory and admission count.
internal val Message.charge: Long get() = bytes.toLong() + 64
