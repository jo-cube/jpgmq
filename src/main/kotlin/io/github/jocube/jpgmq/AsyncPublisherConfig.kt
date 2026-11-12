package io.github.jocube.jpgmq

import kotlinx.coroutines.CompletableDeferred
import java.time.Duration

public data class AsyncPublisherConfig(
    public val maxBatchRecords: Int = 512,
    public val maxBatchBytes: Long = 1024L * 1024,
    public val linger: Duration = Duration.ofMillis(10),
    public val maxBufferedRecords: Int = 4096,
    public val maxBufferedBytes: Long = 8L * 1024 * 1024,
) {
    init {
        require(maxBatchRecords in 1..10_000) { "maxBatchRecords must be between 1 and 10,000." }
        require(maxBatchBytes in 1..64L * 1024 * 1024) { "maxBatchBytes must be between 1 and 64 MiB." }
        require(maxBufferedRecords in maxBatchRecords..65_536) { "maxBufferedRecords must cover a batch and be at most 65,536." }
        require(maxBufferedBytes >= maxBatchBytes) { "maxBufferedBytes must cover maxBatchBytes." }
        require(!linger.isNegative && linger <= Duration.ofMinutes(1)) { "linger must be between zero and one minute." }
    }
}

// No Job/cancel surface: cancellation of an await must not relinquish borrowed buffers
// while the accepted record may still be queued or executing in JDBC.
public class PendingPublication internal constructor() {
    @get:JvmSynthetic internal val result: CompletableDeferred<PublishedRecord> = CompletableDeferred()
    public val isCompleted: Boolean get() = result.isCompleted
    public suspend fun await(): PublishedRecord = result.await()
}
