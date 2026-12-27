# Consuming topics

Run the [service loop](../README.md#a-service-loop) with one caller per
`Consumer`. Only `wakeup` and `close` may overlap another call.

## Joining a group

Call `subscribe` once with an open topic or a nonempty collection of
distinct topics. They can have different cleanup policies. The consumer
copies the collection. To change it, close and replace the consumer.
The first poll joins the group.

Keep the same `groupId` to resume. The group saves a position (the next
offset to read) for each partition. Closing the last subscriber leaves
those positions intact until [explicit deletion](production.md#changing-and-removing).
A new name starts another group.

`autoOffsetReset` applies only where no position exists. `LATEST` starts
after the messages already there. `EARLIEST` starts at the retention
floor, the lowest offset still allowed by age. Neither resets an expired
position.

To add a topic, grant access and start new members subscribed to both
topics. Finish and commit the old members’ work before closing them.
Only members subscribed to a topic share its partitions.

## Poll and acknowledge

Keep polling after empty results. `poll(Duration.ZERO)` waits for one
attempt. A positive timeout can return an empty batch while SQL keeps
running. `wakeup()` interrupts this wait or the next with `WakeupException`.
Thread interruption throws `InterruptedException`. Neither cancels the
SQL. Later queries and writes wait behind it and a later poll can
report its error.

Each `ConsumerRecord` has a `topicPartition`, offset, database append
time, nullable key and value bytes and ordered headers. One fetch can
feed several polls. Delivery and [memory limits](production.md#distance-and-memory)
apply across topics. After an empty read the consumer returns the
connection and waits 10 ms before retrying. The delay doubles up to the
shortest of `fetchMaxWait`, one third of `maxPollInterval` and the time
left in this poll.

**Never abandon a batch and commit a later one.** If you give up on work,
close and reopen from saved positions. Close never commits automatically.

- Plain `commit()` saves all outstanding deliveries. Plain `commit(batch)`
  saves through that poll across the subscription. Repeating a plain
  commit or saving an older batch in the same delivery sequence does nothing.
- **Commit the batch you processed.** If the next poll is empty,
  `commit(emptyBatch)` can still save the previous batch. It does so
  after a completed read. If the read is still running or a callback
  was postponed, it saves nothing. Both empty results look the same.
- Rejection, rollback, loss of ownership or a seek invalidates outstanding
  batches. After the consumer discards unsaved records, `commit()` can
  fail until you poll again. Never use it to test ownership. With nothing
  to save it can succeed without contacting PostgreSQL, even inside a
  listener before the first delivery.

To identify a repeat within one database history use topic, partition and
offset. [Failover can reuse offsets](production.md#crash-and-failover).

## Saving results with the acknowledgement

To save SQL results and progress together call `commit(batch) { db -> … }`
once per nonempty batch in delivery order. Run all SQL synchronously
through `db` on the calling thread, including [publishing](publishing.md#publish-with-application-data).
You may use savepoints. Never retain or close the connection or keep its
statements. Close the consumer outside the block. Leave settings and
transaction boundaries alone. An explicit SQL `COMMIT` can save results
separately and cause acknowledgement to fail.

For a nonempty batch the block advances only the partitions that delivered
records. It fails if you left earlier records unsaved on one of them.
Other partitions can commit independently. If your block throws, the
consumer rolls back and passes the error back unchanged. Discard
outstanding batches and poll again. The library never retries your block.
External actions can repeat.
See [a message that always fails](troubleshooting.md#a-message-always-fails).

### Compacted records

Apply retained values and delete markers (null values), then recent
changes, in offset order per partition. `EARLIEST` starts at the age
floor, zero without age expiry. When compaction removes an older value,
the reader can pass its offset without delivering a record. This is a
**skip**. An entire poll can contain only skips.

You can keep polling without saving skips. Suppose cleanup removed offsets
4 and 5 and the reader passed both without delivering a value. If you
restart at the saved position 4 after a delete marker expired, you may
get an expiry error. To save the new position 6, pass that empty batch
**with a block**. The consumer runs the block only for new skips.
Otherwise it leaves earlier batches valid and does nothing.

Avoid plain `commit(emptyBatch)` in a loop that saves SQL results.
It could acknowledge earlier records without saving their results.
The [in-memory price map](rebuilding.md#state-in-memory) uses plain
commits throughout. It applies every record before committing and
rebuilds from scratch on restart.

## Handling failures

- After `CommitException` (a subclass of `SQLException`), including confirmed cancellation
  (`NOT_COMMITTED`) or [`UNKNOWN`](troubleshooting.md#the-result-is-unknown),
  discard outstanding batches and poll again.
- On `DataLossException`, stop. The position is beyond the head (the
  next offset a writer will use). Check the seek target, failover and
  which database has the authoritative history.
- On `ExpiredMessagesException`, inspect `topicPartition`. The missing
  range (gap) starts at `from` and ends just before `until`. The error
  repeats until resolved. On compacted topics even a gap with no visible
  values can hide a forgotten delete. [Clear and restart](rebuilding.md#durable-state).
- A statement inside your block can throw a plain `SQLException`.
  The consumer rolls back the block. Discard the batch and poll again.
- On other SQL errors while reading, keep outstanding deliveries. Check
  SQLSTATE, primary, isolation, pool, grants and repeated membership
  changes. Back off and limit retries. Fix invalid arguments or concurrent use.

On `DELETE` **finish and save earlier work before seeking**. The reported
gap can exclude records already delivered but still uncommitted. If you
dropped those batches, reopen and inspect the gap again. After rollback
or a change of owner, poll for the current gap. It can now include those
earlier records. Stop, replay retained history or deliberately skip the
missing range with `seek(error.topicPartition, error.until)`.

For a `DELETE` subscription with no outstanding work, let `approve` check
the partition and exact range against an operator’s decision. Use
`java.time.Duration` and the jpgmq imports from the quick start.

```kotlin
fun pollOrders(reader: Consumer, approve: (ExpiredMessagesException) -> Boolean): ConsumerBatch {
    while (true) {
        try {
            return reader.poll(Duration.ofSeconds(1))
        } catch (error: ExpiredMessagesException) {
            if (!approve(error)) throw error
            reader.seek(error.topicPartition, error.until)
        }
    }
}
```

This saves the skip immediately. For a price map, [rebuild instead](rebuilding.md#state-in-memory).

## Changing members

Keep committing and polling. During a planned transfer (handover) a
waiting reader can receive empty batches. As soon as the owner learns
about the transfer on a read or acknowledgement, it stops delivering
that partition. Polling releases it once the work is saved or after
`maxPollInterval` from notice, even with unsaved work.

A background heartbeat renews the reader’s lease every third of the
shorter of `sessionTimeout` and `maxPollInterval`. It retries a failure
once immediately. If the lease expires or the reader misses the poll
deadline, another member can take its place (takeover). The owner can
still commit on the same server until removal. After takeover it cannot
advance the saved position, even if it still has buffered records.
It may take one heartbeat interval plus a poll in progress to notice.

### Assignment callbacks

Pass a `ConsumerRebalanceListener` to `subscribe`. The consumer checks
ownership after each callback. When several are due it calls them in
this order.

1. `onPartitionsLost` — discard state. The partitions are already absent
   from `assignment()`. By default this calls `onPartitionsRevoked`.
   Override it if your revocation handler commits.
2. `onPartitionsRevoked` — finish work while still assigned. Even if the
   transfer request goes away, this assignment ends.
3. `onPartitionsAssigned` — initialize state or seek before delivery.
   A lost partition can return in the same poll.

`poll` or `close` runs callbacks on your thread without holding a pool
connection. Inspect state, query offsets, pause, resume, seek or commit
here. Never poll, subscribe or close inside. Heartbeats continue during
poll callbacks, but your work counts towards the poll deadline.

If a callback throws, the caller gets the error. Successful writes stand.
A later poll can repeat `onPartitionsAssigned` for partitions still held.
Once `onPartitionsAssigned` starts, even if it throws, the consumer can
report that partition lost or revoked. It sends neither notice before
assignment starts. If the loss or revocation handler fails, it gets no retry.
A change
during a callback can yield an empty poll and another notice next time.

`close` stops a waiting poll and waits for active code. It checks
ownership before revoking remaining assignments on the closing thread.
If that check fails it reports loss, tries to leave the group and
propagates the error. On timeout it stops renewing the lease and queues
departure after active work. It can miss callbacks. Discard state in
`finally` and [retry close](production.md#timeouts-and-shutdown).
If departure fails, the lease expires on its own.

## Local progress

Subscribe first or local calls throw `IllegalStateException`. `assignment()`
returns the last observed set, initially empty. For an assigned
`TopicPartition` p, `position(p)` is the next local offset, `committed(p)`
the last observed saved offset and `currentLag(p)` the last head minus
position. Lag can be negative after a seek. These calls never query
PostgreSQL, wait for a pending read or prove ownership.

## Seeking and pausing

Save earlier work first. **Every seek saves immediately and invalidates
all batches.** Unsaved work on other partitions replays.
`seek(p, offset)` sets a nonnegative next offset. `seekToBeginning` and
`seekToEnd` read and save the retention floors or heads in one transaction
for one assigned partition or a nonempty collection. The block form of
`seekToBeginning` follows the commit block rules.

You can `pause(partitions)` or `resume(partitions)` on assigned partitions
even during a pending read. Both act locally and tolerate repeated calls.
`paused()` returns an immutable set. Keep polling. Pausing stops delivery
there while writes and membership changes continue. New assignments
start unpaused. Unchanged ones can stay paused. After resume a reader
can still deliver compacted records from its original snapshot. The next
fetch checks whether it can continue from the end of that buffer.
[Handle expiry](#handling-failures) if needed.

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
