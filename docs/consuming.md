# Consuming topics

Run the [service loop](../README.md#a-service-loop) with one caller per
`Consumer`. Only `wakeup` and `close` may overlap another call.

## Joining a group

Subscribe once to one opened topic or a nonempty collection of distinct
topics. The consumer copies the collection. Policies may differ. To change
it, close and replace the consumer. The first poll joins.

Keep the same `groupId` forever to resume. A new name starts again.
Only missing positions use `autoOffsetReset`. `LATEST` skips existing
messages. `EARLIEST` starts at the retention floor. Removing the last
subscriber preserves positions until [explicit deletion](production.md#changing-and-removing).
To add a topic, grant access, subscribe new members to both and finish
and commit old members’ work before closing them. Only subscribers share a topic.

## Poll and acknowledge

Keep polling after empty batches. `poll(Duration.ZERO)` waits for one
attempt. A positive timeout can return empty while SQL continues.
`wakeup()` ends this wait or the next with `WakeupException`.
Interruption throws `InterruptedException`. Neither cancels SQL. Its error
can reach a later poll. Queries and writes queue behind it.

Use `record.topicPartition` to identify the source. Each `ConsumerRecord`
has an offset, append time, nullable key and value bytes and ordered headers.
One fetch can feed several polls. Delivery and [memory limits](production.md#distance-and-memory)
span topics. Empty reads release the connection and back off from 10 ms,
doubling up to `fetchMaxWait`, a third of `maxPollInterval` or the remaining
wait, whichever is shortest.

**Never drop a batch and keep committing.** Plain `commit()` saves all
deliveries. `commit(batch)` saves through that poll across the subscription.
Even an empty completed poll can save earlier work. A timeout while reading
or a deferred callback can carry no progress. Size cannot tell you which.
Close never commits automatically.

Process in order. Repeating a plain commit or saving an earlier batch in
the same run does nothing. Rejection, rollback, loss or seek invalidates
outstanding batches. After discarded work `commit()` can fail until
another poll. It can also succeed without proving ownership, even in
a listener before delivery. If you abandoned work, reopen from saved positions. Within one database history identify repeats by topic,
partition and offset. [Failover can reuse offsets](production.md#crash-and-failover).

## Saving results with the acknowledgement

Use `commit(batch) { db -> … }` once per nonempty batch in delivery
order. Use only `db` synchronously on the calling thread, including for
[publishing](publishing.md#publish-with-application-data). Savepoints are
allowed. Never retain or close the connection or keep its statements.
Close the consumer outside the block. Leave settings and transaction
boundaries alone. SQL `COMMIT` can save effects separately and cause
acknowledgement to fail.

For a nonempty batch the block saves only partitions delivering records. An
earlier unsaved record on one of them makes it fail. Other partitions
can commit independently. Block errors roll back and propagate unchanged.
Discard outstanding batches and poll again. The library never retries
your block. External work can repeat.

### Compacted records

Apply retained values and delete markers, then recent records, in offset
order per partition. Replacements leave gaps. `EARLIEST` starts at the age
floor, zero without age expiry.

You can ignore empty intervals. Skips need no acknowledgement, but a restart
from an older saved position can report expiry even where you saw no values.
An empty batch with new skips can run the block to save them. With no such
progress it leaves earlier batches valid and skips the block. Never mix in
a plain empty commit to advance past skips. See [rebuilding](rebuilding.md).

## Handling failures

- `CommitException`, including confirmed cancellation (`NOT_COMMITTED`)
  and [`UNKNOWN`](troubleshooting.md#the-result-is-unknown). Discard batches
  and poll again.
- Other SQL errors on read. Keep outstanding deliveries. Check SQLSTATE,
  primary, isolation, pool, grants and repeated membership changes.
  Back off and limit retries. Correct invalid arguments and concurrent use.
- `DataLossException`. Stop. The position exceeds the head. Check the seek
  target, failover and authoritative history.
- `ExpiredMessagesException`. Inspect `topicPartition` and `[from, until)`.
  Expiry repeats until resolved. On compacted topics even skipped offsets
  can hide a forgotten delete. [Clear and restart](rebuilding.md#durable-state).

On `DELETE` **finish and save earlier work before seeking**. The gap may
exclude uncommitted deliveries. If dropped, reopen and inspect again.
After rollback or ownership change poll for the current gap. It may now
include earlier records. Stop, replay retained history or deliberately skip
with `seek(error.topicPartition, error.until)`.

## Changing members

Commit and keep polling. A waiting member can receive empty batches.
On learning of a transfer by read or acknowledgement the owner stops
delivering that partition. Poll releases it when saved or after
`maxPollInterval` from notice, even with unsaved work.

Heartbeats run separately every third of the shorter of `sessionTimeout`
and `maxPollInterval` and retry a failure once immediately. Lease expiry
or missing the poll deadline allows takeover. Until removal the owner can
still commit on the same server. Buffered reads can miss takeover for one
heartbeat interval plus a poll in flight.

### Assignment callbacks

Pass a `ConsumerRebalanceListener` to `subscribe`. Expect this order with
an ownership check after each callback.

1. `onPartitionsLost`. Discard local state. Lost partitions have left
   `assignment()`. Override the default call to `onPartitionsRevoked`
   if that method commits.
2. `onPartitionsRevoked`. Finish work while still assigned. Even a
   withdrawn transfer ends this assignment.
3. `onPartitionsAssigned`. Initialize or seek before delivery. A lost
   partition can return in the same poll.

Poll or close runs callbacks on your thread without holding a loan.
Inspect, query offsets, pause, resume, seek or commit here. Never poll,
subscribe or close inside. Heartbeats continue during poll callbacks.
The poll deadline includes your work.

Errors propagate. Successful writes stand. Only assignment can retry.
Loss and revocation apply only once assignment notification began.
Changes during callbacks may produce an empty poll and another notice next time.

Close stops a waiting poll and waits for active code. It checks ownership
before revoking remaining assignments on the closing thread. A failed check
reports loss and propagates after attempting departure. Timeout stops
renewal and queues departure after active work. Callbacks can be skipped.
Discard state in `finally` and [retry close](production.md#timeouts-and-shutdown).
Failed departure leaves the lease to expire.

## Local progress

Subscribe first or local calls throw `IllegalStateException`. Use `assignment()` for the last observed set, initially
empty. For assigned `TopicPartition` values, `position(p)` is the next
local offset, `committed(p)` the last observed saved offset and
`currentLag(p)` the last head minus position, possibly negative after seek.
These calls never query PostgreSQL, wait for a pending read or prove ownership.

## Seeking and pausing

Save earlier work first. **Every seek saves immediately and invalidates
all batches.** Unsaved work on other partitions replays.
`seek(p, offset)` sets a nonnegative next offset. `seekToBeginning` and
`seekToEnd` atomically sample and save floors or exclusive heads for one
assigned partition or a nonempty collection. The block form of
`seekToBeginning` follows the commit block rules.

Call `pause(partitions)` or `resume(partitions)` on assigned partitions
even during a pending read. Both are local and idempotent. `paused()`
returns an immutable set. Keep polling. Delivery stops there but heads,
membership and transfers advance. New assignments start unpaused.
Unchanged assignments can stay paused. A compacted buffer drains from
its original snapshot. The next fetch checks validity at its end. Handle expiry as [above](#handling-failures).

## Offsets

Use `beginningOffsets` or `endOffsets` even before subscribing. Each reads
a nonempty collection in one query without moving or refreshing lag.
Beginning is the first retained offset (head if empty) or compacted age
floor. End is the next publication offset.

### Starting at a time

Call `offsetsForTimes` to find the first retained message at or after
each requested `Instant`, or null. One query covers even unassigned
partitions. It moves nothing. Read ends first to include arrivals
between queries.

```kotlin
c.subscribe(topic, object : ConsumerRebalanceListener {
    override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
        val ends = c.endOffsets(partitions)
        for ((p, found) in c.offsetsForTimes(partitions.associateWith { target })) {
            c.seek(p, found?.offset ?: ends.getValue(p))
        }
    }
})
```

This replays on every assignment. Remember which partitions started
if repeats matter. Allow for [clock changes](looking-inside.md#what-came-in-last-or-at-three-oclock).
