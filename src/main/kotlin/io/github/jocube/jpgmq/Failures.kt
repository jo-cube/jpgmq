package io.github.jocube.jpgmq

import java.sql.SQLException
import java.util.concurrent.Future

/** What a failed publication or position write can prove. Use [CommitException] or [PublicationException] to decide what to do. */
public enum class WriteOutcome {
    /** No commit by this operation. Correct the cause before retrying. Roll back caller transactions. */
    NOT_COMMITTED,
    /** The transaction may have committed. */
    UNKNOWN,
}

/**
 * Publication failed. Check [cause] and [outcome]. After [WriteOutcome.UNKNOWN], a retry can duplicate
 * messages. Reuse a stable event ID and have readers ignore duplicates.
 */
public class PublicationException internal constructor(
    /** What the publisher could establish about storage. */
    public val outcome: WriteOutcome,
    cause: Throwable,
) : SQLException("${cause.diagnostic()} [$outcome]" + when {
    outcome == WriteOutcome.UNKNOWN -> " A retry may duplicate messages. Use the same event ID to detect repeats."
    cause is SQLException && cause.sqlState == "42P01" -> " The topic may have been deleted. Reopen it before publishing."
    cause is OutOfMemoryError -> " Publication ran out of memory before commit. Check heap and outstanding calls."
    else -> ""
}, (cause as? SQLException)?.sqlState, cause)

/** The calling thread was interrupted during admission or while awaiting an immediate publication. */
public class PublishInterruptedException internal constructor(
    /** Eventual result if accepted. Null means no work was admitted. Cancellation cannot stop the write. */
    public val pending: Future<List<PublishedRecord>>?,
) : InterruptedException(if (pending == null) "NOT_COMMITTED. Admission interrupted." else "Publication still pending. Check the pending result before retrying.")

/**
 * Discard outstanding batches and poll again, even after [WriteOutcome.UNKNOWN].
 * SQL on the supplied connection commits with the position. External effects can repeat.
 */
public class CommitException internal constructor(
    /** What the consumer could establish about the transaction. */
    public val outcome: WriteOutcome,
    cause: Throwable,
) : SQLException("${cause.diagnostic()} [$outcome]" + when (outcome) {
    WriteOutcome.NOT_COMMITTED -> if (cause is SQLException) " Discard outstanding batches and poll again." else ""
    WriteOutcome.UNKNOWN -> " Discard outstanding batches and poll again. Effects outside this transaction can repeat."
}, (cause as? SQLException)?.sqlState, cause)

/** A call to [Consumer.wakeup] interrupted a poll. The consumer can poll again. */
public class WakeupException internal constructor() : RuntimeException("Consumer woken up.")

/**
 * Retention removed history in [topicPartition] from [from] inclusive to [until] exclusive.
 * Save earlier deliveries before skipping the gap with [Consumer.seek].
 */
public class ExpiredMessagesException internal constructor(
    public val groupId: String,
    public val topicPartition: TopicPartition,
    public val from: Long,
    public val until: Long,
) : SQLException("Group $groupId lost messages in $topicPartition within offsets [$from, $until). Seek explicitly.")

/** The requested [position] exceeds the database [head]. Check the seek target and primary before continuing. */
public class DataLossException internal constructor(
    public val groupId: String,
    public val topicPartition: TopicPartition,
    public val position: Long,
    public val head: Long,
) : SQLException("Group $groupId, $topicPartition. Position $position exceeds head $head. Check the seek target and failover history.")
