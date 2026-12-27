package io.github.jocube.jpgmq

import java.sql.SQLException
import java.util.concurrent.Future

/** What a failed publication or position write can prove. Neither result authorizes an automatic retry. */
public enum class WriteOutcome {
    /** No commit by this operation. Correct the cause before retrying. Roll back caller transactions. */
    NOT_COMMITTED,
    /** A commit is possible. Check durable application state before repeating work. */
    UNKNOWN,
}

/** Publication failed. Inspect [outcome] before retrying and [cause] for the underlying failure. */
public class PublicationException internal constructor(
    /** What the publisher could establish about storage. */
    public val outcome: WriteOutcome,
    cause: Throwable,
) : SQLException("${cause.diagnostic()} [$outcome]" + when {
    outcome == WriteOutcome.UNKNOWN -> " Check durable state before retrying. A retry may duplicate messages."
    cause is SQLException && cause.sqlState == "42P01" -> " The topic may have been deleted. Reopen it before publishing."
    cause is OutOfMemoryError -> " Publication ran out of memory before commit. Check heap and outstanding calls."
    else -> ""
}, (cause as? SQLException)?.sqlState, cause)

/** The calling thread was interrupted during admission or while awaiting an immediate publication. */
public class PublishInterruptedException internal constructor(
    /** Eventual result if accepted. Null means no work was admitted. Cancellation cannot stop the write. */
    public val pending: Future<List<PublishedRecord>>?,
) : InterruptedException(if (pending == null) "NOT_COMMITTED. Admission interrupted." else "Publication still pending. Check the pending result before retrying.")

/** Position write failed. Discard outstanding batches and poll again. Reconcile effects first if [outcome] is unknown. */
public class CommitException internal constructor(
    /** What the consumer could establish about the transaction. */
    public val outcome: WriteOutcome,
    cause: Throwable,
) : SQLException("${cause.diagnostic()} [$outcome]" + when (outcome) {
    WriteOutcome.NOT_COMMITTED -> if (cause is SQLException) " Discard outstanding batches and poll again." else ""
    WriteOutcome.UNKNOWN -> " Check durable effects before replay. Poll to resolve the pending write."
}, (cause as? SQLException)?.sqlState, cause)

/** A call to [Consumer.wakeup] interrupted a poll. The consumer can poll again. */
public class WakeupException internal constructor() : RuntimeException("Consumer woken up.")

/**
 * Retention removed history in [topicPartition] from [from] inclusive to [until] exclusive.
 * Save any work delivered before the gap first, because seeking past the gap saves a position behind it.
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
