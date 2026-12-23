package io.github.jocube.jpgmq

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

public data class PublisherConfig @JvmOverloads constructor(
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

    @Throws(ExecutionException::class, InterruptedException::class)
    public override fun get(): PublishedRecord = result.get()[index]

    @Throws(ExecutionException::class, InterruptedException::class, TimeoutException::class)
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

private const val SEND_LIMIT = 2000

internal class Batch(val topic: Topic) {
    val started = System.nanoTime()
    val work = Work()
    val messages = ArrayList<Message>()
    var bytes = 0L
    var queued = false

    fun accepts(message: Message): Boolean =
        messages.size < SEND_LIMIT && bytes + message.charge <= MAX_CALL_BYTES

    fun add(message: Message): SendFuture {
        messages.add(message)
        bytes += message.charge
        return SendFuture(work.result, messages.lastIndex)
    }
}

// Charge even empty records, bounding both memory and admission count.
internal val Message.charge: Long get() = bytes.toLong() + 64
