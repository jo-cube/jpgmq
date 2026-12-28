package io.github.jocube.jpgmq

import java.util.concurrent.CompletableFuture
import java.util.concurrent.ExecutionException
import java.util.concurrent.Future
import java.util.concurrent.TimeUnit
import java.util.concurrent.TimeoutException

/** A read-only view of one position in a shared, irrevocable batch. */
public class SendFuture internal constructor(
    private val result: CompletableFuture<List<PublishedRecord>>,
    private val index: Int,
) : Future<PublishedRecord> {
    /** Always false. A caller cannot cancel other records in the batch. */
    public override fun cancel(mayInterruptIfRunning: Boolean): Boolean = false
    public override fun isCancelled(): Boolean = false
    public override fun isDone(): Boolean = result.isDone

    /** Wait without a deadline. Interruption leaves the write running. [ExecutionException] wraps storage failures. */
    @Throws(ExecutionException::class, InterruptedException::class)
    public override fun get(): PublishedRecord = result.get()[index]

    /** As for [get], but throws [TimeoutException] if the wait expires. The receipt remains valid. */
    @Throws(ExecutionException::class, InterruptedException::class, TimeoutException::class)
    public override fun get(timeout: Long, unit: TimeUnit): PublishedRecord = result.get(timeout, unit)[index]

    /** Observe on an independent virtual thread. Cancelling this stage leaves the write and other observers alone. */
    public fun toCompletableFuture(): CompletableFuture<PublishedRecord> {
        val observer = CompletableFuture<PublishedRecord>()
        result.whenComplete { records, failure ->
            try {
                val stored = if (failure == null) records[index] else null
                Thread.startVirtualThread {
                    if (failure == null) observer.complete(stored) else observer.completeExceptionally(failure)
                }
            } catch (error: Throwable) {
                // No observer thread started. Do not leave an independent future pending.
                observer.completeExceptionally(error)
            }
        }
        return observer
    }
}
