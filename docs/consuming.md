# Consuming topics

Subscribing starts [automatic cleanup](cleanup.md) unless you set
`automaticCleanup = false`. A paused consumer stays subscribed.

Use a writable READ COMMITTED pool with either auto-commit setting and finite pool,
statement and network timeouts. Use the same durable primary as the publisher.
The application closes the pool after closing its handles.

```kotlin
Consumer(pool, ConsumerConfig("invoices") { autoOffsetReset = AutoOffsetReset.EARLIEST }).use { reader ->
    reader.subscribe(topic)
    val batch = reader.poll(Duration.ofSeconds(5))
    for (record in batch) process(record)
    reader.commit(batch)
}
```

Java callers can use the same defaults and catch SQLException, including
ExpiredMessagesException and CommitException. The effects overload takes a
ConsumerEffects lambda that can call JDBC and throw SQLException directly.
The enclosing method can declare SQLException, InterruptedException and
TimeoutException for the following example.

```java
try (var reader = new Consumer(pool, new ConsumerConfig("invoices", o -> o.setAutoOffsetReset(AutoOffsetReset.EARLIEST)))) {
    reader.subscribe(topic);
    var batch = reader.poll(Duration.ofSeconds(5));
    if (!batch.isEmpty()) reader.commit(batch, connection -> storeResults(connection, batch));
}
```

Subscribe once with a Topic or a nonempty collection of distinct topics,
for example `reader.subscribe(listOf(invoices, payments, prices))`. The
consumer copies the collection. All three cleanup policies can share a
subscription. The first poll joins the group. Group names use the topic
name rules. The first use of each topic saves every partition's starting
position before delivery. The default LATEST skips existing messages.
EARLIEST starts at the first retained offset, or the head if empty.
Adding another subscriber never resets an existing position. Consumers
in different groups read independently.

For a rollout from invoices to invoices and payments, start new members
with both topics under the same group name. Only new members can receive
payments. Finish and commit each old member’s last batch before closing it.
To drop payments, roll back to members subscribed only to invoices. Saved
payment positions remain without owners until someone subscribes again.
The application needs read rights on every subscribed log and, for
compacted topics, its latest values. See [production](production.md).

Poll returns a list of ConsumerRecord with a `topicPartition` (a `TopicPartition(topic, partition)`), offset, timestamp,
nullable byte keys and values, and ordered headers. It may return fewer than
maxPollRecords (1 to 8,192, default 500). Zero timeout requests one attempt. Waiting for
data releases the connection. Interrupt or call wakeup from another thread
to stop waiting. Catch InterruptedException or WakeupException and poll
again. A wakeup issued in advance affects the next poll. Use one caller at
a time. Concurrent calls other than wakeup and close are errors.

On an empty read the pause starts at 10 ms and doubles up to
`fetchMaxWait` (default 500 ms, like Kafka's `fetch.max.wait.ms`).
Set a positive whole number of milliseconds up to one day. Even the
first pause respects a smaller limit. A quiet topic at the cap adds
about 250 ms on average for randomly timed arrivals, plus query and
pool time. A shorter pause costs more queries. One empty look took
about 0.14 ms of server time in a local test. A continuous idle poll
at the default cap makes about 120 looks a minute.

A commit certifies **all** deliveries through that batch. commit() includes
everything delivered. Older or repeated commits within that run do nothing.
Invalidation retires every old batch token. If it discarded unsaved
deliveries, commit() fails with NOT_COMMITTED until a successful poll
establishes a new delivery position. With nothing outstanding, commit()
remains a local no-op even after a seek or assignment change. A timeout during a read does not
establish a position. After a crash, messages since the last saved position can repeat. Make
external operations idempotent. Use topic, partition and offset as identity.

A batch can span topics. Use `record.topicPartition` for state and seeks.
A record also exposes `topic` and `partition` directly. Both gap errors identify the affected `topicPartition`. One acknowledgement advances all affected topics or none, including
when a block saves application results. Partition order is local to one
topic and partition. Both fetch limits cover the subscription as a whole.

A fetch fills a local buffer up to `fetchMaxBytes` (default 1 MiB).
The physical row estimate can shorten a fetch and never exceeds 16,384
log rows. Each row can hold several records.
Allow at least 64 bytes per record, plus one final log row that crosses
the budget. One poll drains up to `maxPollRecords`, possibly less.

## Changing members

When another consumer joins, the group announces transfers to living
holders. The next database read or acknowledgement reports the change.
Delivery stops on those partitions. Commit the batches you already have.
The library gives up each partition in poll once its deliveries are saved.
Keep polling after a commit or seek to finish a transfer.
Unrelated buffered records remain available. A new member may see empty
polls until its first transfer. Keep polling. The view
`jpgmq.consumer_lag.next_member_id` shows a pending recipient.

If you keep polling without acknowledging, the library gives up the
partition after `maxPollInterval` from noticing the request. A forced loss
invalidates outstanding batches and rewinds unsaved work. Closing gives
up all partitions immediately, including unsaved deliveries.

The heartbeat runs independently every third of the shorter of sessionTimeout
and maxPollInterval, normally every 15 seconds. After sessionTimeout (45 seconds)
without renewal or maxPollInterval (five minutes) without polling, another
member can take over immediately. An expired, unreplaced owner can still
commit. A buffered read can miss a takeover for one heartbeat interval plus
a poll already in flight. Ownership and generation still fence all writes.

### Assignment callbacks

Pass a ConsumerRebalanceListener to subscribe(topic, listener) or
subscribe(topics, listener). Override just the methods you need in Kotlin
or Java. Poll reports nonempty changes in this order.

1. onPartitionsLost means ownership ended without a handover. Discard
   local state. The default calls onPartitionsRevoked, as in Kafka.
2. onPartitionsRevoked runs once while you can still finish and commit.
   Delivery has stopped. Work can be acknowledged on a later poll cycle
   until the handover deadline. Even a withdrawn transfer now ends this
   assignment. Returning partitions get a new assignment callback.
3. onPartitionsAssigned runs before delivery. Initialize state or seek here.
   Both assigned and revoked do nothing by default.

The thread calling poll or close runs the listener with no connection
reserved. Heartbeats continue, and maxPollInterval includes callback time.
You can inspect state, seek and commit, including a transaction block.
Do not call poll, subscribe or close inside a callback. A thrown exception
escapes poll unchanged. Only assignment is retried while applicable.
Loss and revocation each end an assignment once, even on failure. They
only cover partitions whose assignment callback at least started.
Successful writes and other effects remain in force. A commit in a loss
callback can fail for discarded work. The next poll or close starts with
a fresh commit scope. Old batches stay invalid. If ownership changes during a callback, poll can return
empty and report the change on its next call.

Close checks ownership and revokes remaining partitions before leaving,
without repeating a completed revoke. Another thread can request close
during a poll. It stops the waiting poll, waits for active code, then runs
shutdown callbacks on the closing thread. If ownership cannot be checked,
close reports loss and propagates the database error after trying to leave.
A deadline cannot interrupt your own callback. After timeout heartbeats
stop and the consumer leaves automatically when active work finishes.
Remaining callbacks can be skipped. Discard local state in a finally block
and call close again to await shutdown before closing the pool.

## Reading compacted topics

For [compacted topics](compaction.md), EARLIEST starts at the age floor
(zero without age expiry). A poll returns retained values and delete
markers in increasing partition offset order, then recent log messages.
Replaced records leave gaps. Both sources share the fetch and record
limits. One retained value counts as one physical row.

You can ignore an empty batch. Skipped offsets require no acknowledgement.
The saved position can lag local progress until you commit a later record
or explicitly commit the empty batch. A restart reads again from the saved
position. If the age floor has passed it, poll reports ExpiredMessagesException
even if the previous process saw no values there. With application effects,
use commit(batch, block) for nonempty batches in order. Such a block
advances only the partitions that delivered records. An empty interval
elsewhere can change hands without invalidating that work.

## Handling failures

- On a compacted topic ExpiredMessagesException means some messages in
  [from, until) expired. A forgotten marker may leave stale state. Use
  seekToBeginning(partition) { connection -> ... } to clear that partition
  and restart in one transaction. It has the same restrictions, rollback
  and lost-reply handling as a commit block.
- For time-based topics ExpiredMessagesException names the missing range [from, until). Stop,
  rebuild or explicitly decide to skip. seek(error.topicPartition, error.until) resumes after
  that gap. With earlier unsaved batches, save them in order first,
  then poll for the current gap. Keep those batches across transport
  errors on later polls too. After a rollback or ownership change, poll for the current
  range before deciding. It may now include earlier uncommitted records.
  seekToBeginning(partition) replays retained history and
  seekToEnd(partition) skips to the head. Seeking saves immediately and
  invalidates outstanding batches. Without a decision the error repeats.
- DataLossException means the head went backwards relative to the requested
  position. Check failover and restore the authoritative history. A mistaken
  seek beyond the end can also cause this error.
- CommitException with `WriteOutcome.NOT_COMMITTED` means the move failed. Discard all
  outstanding batches and poll again. This includes a confirmed cancellation
  of the offset update. UNKNOWN means the outcome could not
  be proved. Reconcile external work before retrying. Poll settles an
  unfinished fence before any further delivery. After takeover even a new
  owner at the target offset cannot prove who committed.
- For a database error check connectivity and pool deadlines and retry poll.
  Always close the consumer. close() waits up to 30 seconds. close(timeout)
  can report TimeoutException while operations finish. Call close again to
  join the workers before disposing of the pool. A failed leave expires
  by lease even if its reply was lost.

See the [protocol](internals/consuming.md) and inspect jpgmq.consumer_lag
for the saved next position, head, distance, owner and lease deadline.
## Saving results with the acknowledgement

```kotlin
if (batch.isNotEmpty()) reader.commit(batch) { connection ->
    for (record in batch) storeResult(connection, record)
    publisher.publish(connection, outgoing)
}
```

Use this overload in delivery order, once per nonempty batch. The start
on each affected partition must equal its saved position. It cannot
certify an earlier unprocessed batch. The consumer borrows one connection
and runs the block on your thread. Use that connection synchronously,
including for publishing. Do not keep it or its statements. Do not
change transaction boundaries or settings, including through SQL.
Savepoints inside the block are allowed. Releasing or rolling back your
own savepoint leaves the rest of the transaction intact.

A thrown error rolls back the transaction and reaches the caller unchanged. Discard every outstanding
batch and poll again. The same applies if ownership changes and the
acknowledgement is rejected. A lost reply is resolved like an ordinary
commit. The library never retries a block. For UNKNOWN, check your own
durable receipt before repeating work. Only changes in this transaction
are atomic with progress. Explicit SQL COMMIT can independently commit
effects and is unsupported. The consumer refuses to acknowledge that
ended transaction. Close the consumer outside the block.

## Local progress

assignment() returns a copy of the last observed set of TopicPartition values,
empty before the first poll. It cannot detect a takeover before a membership
check. Inspection uses the last completed handoff or write and never waits
for a read left behind by a timeout. A subsequent commit still fences stale ownership.

For compacted topics, isCaughtUp(partition) checks one assigned partition.
isCaughtUp() checks only assigned compacted partitions and returns false
when there are none. An unassigned or time-based partition returns false
in a mixed subscription. Both methods reject a subscription with no
compacted topic. Neither method queries PostgreSQL. A later poll can
make the answer false again. See [rebuilding](rebuilding.md) for the state
and acknowledgement requirements.

## Seeking a collection

Pass one TopicPartition or a nonempty collection of assigned partitions
to seekToBeginning or seekToEnd. Each distinct partition moves once.
The library samples all boundaries and saves them atomically in one
statement. A seek takes effect immediately and retires outstanding batches
across the subscription. Use seekToBeginning(partitions) { connection -> ... }
to clear all affected state in the same transaction. The block runs once
and follows the commit block rules above.

## Pausing partitions

Call pause(partitions) and resume(partitions) with assigned partitions.
They are local, idempotent operations even while a timed-out read finishes. paused() returns an immutable set.
Continue polling even when all partitions are paused. No paused records
are delivered. Membership, last observed heads and transfers still advance.
A new assignment starts unpaused. These methods also work in callbacks.

The consumer keeps buffered suffixes up to fetchMaxBytes in total for
paused partitions, in addition to its active fetch. Larger suffixes can
be fetched again. A retained compacted suffix drains locally from the original snapshot.
The next fetch checks validity from its end. Handle an expired rebuild in the usual way.

## Offsets

position(partition) is the local next offset. It can point into a gap on a
compacted topic. committed(partition) is the saved next position as last
observed by this consumer. currentLag(partition) subtracts position from
the last observed head. It counts offsets, including removed values, and
can be negative after a seek beyond that observation. These methods use
the assignment snapshot, require an assigned partition and make no query.
They do not prove continued ownership.

beginningOffsets(partitions) and endOffsets(partitions) return maps in one
query per nonempty collection, even before subscription. Beginning is the
first retained log offset or head for an empty time-based partition.
For compacted topics it is the age floor D. End is the next offset to be
published. Neither lookup moves the consumer or refreshes its local lag.

### Starting at a time

offsetsForTimes(timestampsToSearch) finds the first retained message at or
after a time for each given partition, or null if there is none. It takes one
query for all of them, assigned or not, and moves nothing. Seek to the result.
This goes ten minutes back in every partition this member is assigned:

```kotlin
consumer.subscribe(topic, object : ConsumerRebalanceListener {
    override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
        val start = Instant.now() - Duration.ofMinutes(10)
        val ends = consumer.endOffsets(partitions)
        for ((partition, found) in consumer.offsetsForTimes(partitions.associateWith { start })) {
            consumer.seek(partition, found?.offset ?: ends.getValue(partition))
        }
    }
})
```

Asking for the ends first makes sure that no message arriving in between is
skipped. The callback runs on every assignment, so a partition that changes
its owner goes back again. Use it where reading twice is harmless, or remember
which partitions have started.

Times come from the database clock at the append, not from the publisher. If
that clock was set back, the message found is still at or after the time and
the one before it is older, but an even earlier message can be at or after the
time too. Search for a slightly earlier time, by at least the largest step you
expect the clock to go back, and skip what is too old. A message is stored
with its time shortly before its commit, so one from a long transaction
becomes visible after its time has passed.
