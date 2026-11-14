package io.github.jocube.jpgmq

import java.sql.SQLException
import java.time.Instant

public class ConsumerRecord internal constructor(
    public val topicId: Long,
    public val partition: Int,
    public val offset: Long,
    public val key: ByteArray?,
    public val value: ByteArray?,
    public val headers: List<Header>,
    public val appendedAt: Instant,
)

public data class BootstrapProgress(public val targetOffset: Long, public val complete: Boolean, public val validUntil: Instant?) {
    public val expired: Boolean get() = !complete && validUntil == null
}

public class ConsumerBatch internal constructor(
    records: List<ConsumerRecord>,
    @get:JvmSynthetic internal val origin: Any,
    commits: Map<Int, OffsetCommit>,
    bootstrapCompletions: Set<Int> = emptySet(),
    @get:JvmSynthetic internal val bytes: Long = 0,
) {
    public val records: List<ConsumerRecord> = java.util.List.copyOf(records)
    public val nextOffsets: Map<Int, Long> = java.util.Map.copyOf(commits.mapValues { it.value.nextOffset })
    public val bootstrapCompletions: Set<Int> = java.util.Set.copyOf(bootstrapCompletions)
    @get:JvmSynthetic internal val commits: Map<Int, OffsetCommit> = java.util.Map.copyOf(commits)
    @get:JvmSynthetic @set:JvmSynthetic internal var committed: Boolean = false
}

public class OwnershipLostException internal constructor(message: String, cause: Throwable? = null) : IllegalStateException(message, cause)
public class ProcessingTimeoutException internal constructor(timeout: java.time.Duration) : IllegalStateException(
    "Outstanding consumer batch exceeded processingTimeout=$timeout; create a new consumer to replay uncommitted progress.",
)
public class ConsumerFailedException internal constructor(cause: Throwable) : IllegalStateException("Consumer failed; close it and create a new consumer to recover.", cause)

public enum class ConsumerCommitOutcome { NOT_COMMITTED, UNKNOWN, COMMITTED }

public class ConsumerCommitException internal constructor(
    public val outcome: ConsumerCommitOutcome,
    cause: Throwable,
) : SQLException(
    when (outcome) {
        ConsumerCommitOutcome.NOT_COMMITTED -> "Consumer progress was not committed."
        ConsumerCommitOutcome.UNKNOWN -> "Consumer commit outcome is unknown; inspect durable progress before recovery."
        ConsumerCommitOutcome.COMMITTED -> "Consumer progress committed, but connection cleanup failed."
    },
    if (outcome == ConsumerCommitOutcome.UNKNOWN) "08007" else (cause as? SQLException)?.sqlState,
    cause,
)
