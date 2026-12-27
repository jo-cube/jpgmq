# Consuming topics

Use one caller at a time per `Consumer`. Only `wakeup` and `close` can
overlap a call. The [first message](../README.md#first-message) shows
Kotlin. Here is the Java reader and publisher in
[Dispatch.java](../examples/consumer/src/main/java/example/Dispatch.java).

```java
public static void ship(DataSource pool, Topic orders) throws Exception {
    var config = new ConsumerConfig("audit", o -> o.setAutoOffsetReset(AutoOffsetReset.EARLIEST));
    try (var publisher = new Publisher(pool); var reader = new Consumer(pool, config)) {
        publisher.publish(new PublishRecord(orders, "shipped".getBytes(UTF_8)));
        reader.subscribe(orders);
        while (true) {
            var batch = reader.poll(Duration.ofSeconds(1));
            if (batch.isEmpty()) break;
            for (var record : batch) {
                System.out.println("Order update at offset " + record.getOffset());
            }
            reader.commit(batch);
        }
    }
}
```

The example stops after a quiet second because it knows the writer has
finished. In a service an empty poll only means no records were handed over.
Keep polling, even with every partition paused. Use a
[bounded writable pool](production.md) and close the consumer before the pool.

## Joining a group

Subscribe once with a topic or a nonempty collection of distinct topics.
To change the subscription, close this handle and create another. There
is no manual assignment or unsubscribe step.
The consumer copies the collection. A subscription can mix cleanup policies.
[Automatic cleanup](cleanup.md) starts on subscription by default.
Joining waits for the first poll. Group and topic names use 1–249 ASCII letters, digits, dots,
underscores or hyphens, excluding `.` and `..`.

Only the first use of each group and topic establishes starting positions.
`LATEST` skips existing messages. `EARLIEST` starts at the retention floor.
Adding or replacing a member preserves saved positions. Groups are independent.

To add a topic during a rollout, subscribe new members to both topics and
[grant access](production.md#database-rights). Finish and commit old members'
work before closing them. Only subscribers share a topic. Removing the last
subscriber leaves its saved positions intact.

## Poll and acknowledge

Each `ConsumerRecord` has a topic, partition, offset, database append time,
nullable binary key and value, and ordered headers. Use `topicPartition` as
the identity for state and seeks. A batch can span topics. The limits apply
across the subscription.

`poll(Duration.ZERO)` waits for one attempt. A positive timeout can return an
empty batch while a read continues. Database limits still apply to the read.
Interrupt the caller or call `wakeup()` from another thread to stop waiting.
Catch `InterruptedException` or `WakeupException`. An early wakeup affects
the next poll. Neither action cancels the SQL. A later poll can receive
its error. Local inspection stays available while a read finishes, but
offset queries and writes queue behind it.

After an empty read the pause starts at 10 ms and doubles up to the smallest
of `fetchMaxWait`, one third of `maxPollInterval` and the time left. The
connection returns to the pool during pauses. A fetch can feed several polls.
`maxPollRecords` limits each delivery. `fetchMaxBytes` limits the fetch with
room for a final crossing row. See [memory and limits](production.md#distance-and-memory).

There is no auto-commit, including on close. `commit()` saves everything
delivered. `commit(batch)` saves through that poll across the subscription.
After a plain commit, repeating it or committing an earlier batch in the
same run does nothing.

**Never drop a batch and keep committing.** Suppose you poll A, leave it
unprocessed, then receive an empty B. Even `commit(B)` can save A. A
completed empty poll carries earlier progress. A timeout while SQL is
running carries none. You cannot tell which by counting records.
A seek past A also saves the new position immediately, even when you are
only trying to cross a later gap.

For database effects, commit each nonempty batch in order with
[`commit(batch, block)`](#saving-results-with-the-acknowledgement) and
ignore empty batches. If you abandon work, stop and reopen from the saved
positions before continuing. Do not switch to a plain commit to make
progress.

Rejection, rollback, loss and seeks retire old tokens. After discarded
deliveries a bare commit can fail until you poll again. A listener can
make a bare commit possible as soon as the next fetch starts, even if
the poll fails. A successful commit with nothing to save is local and
does not establish that work was processed or that you still own it.

Within one database history, use topic, partition and offset to recognize
repeats. See [crash and failover](production.md#crash-and-failover) before
reusing offsets after promotion.

## Changing members

A new subscriber can see empty polls while waiting for a transfer.
`jpgmq.consumer_lag.next_member_id` identifies the recipient. The old owner
learns of a transfer on a database read or acknowledgement, stops delivering
that partition and can still finish its work. Keep polling after committing
or seeking. Poll releases saved partitions. After `maxPollInterval` from
notice it can release even unsaved work, invalidating outstanding batches.

Heartbeats run independently every third of the shorter of `sessionTimeout`
and `maxPollInterval`. After a failed attempt the consumer retries once
immediately, then waits another interval. Lease expiry or missing the
poll deadline permits takeover. A buffered read can miss a takeover for one heartbeat interval
plus a poll in flight. A lease can expire before the group removes its owner. Until removal the
owner can still commit on the same server.
Every write checks ownership, generation and the PostgreSQL server start
time. After a [restart or failover](production.md#crash-and-failover), the
new primary refuses old batches even before another member takes over.

### Assignment callbacks

Pass a `ConsumerRebalanceListener` to `subscribe`. Poll reports changes in
this order, with a membership check after each callback.

1. `onPartitionsLost` means ownership ended. Discard local state. It calls
   `onPartitionsRevoked` by default. Override it if your revoke method commits.
2. `onPartitionsRevoked` runs once while work can still be committed. Even a
   withdrawn transfer ends this assignment. Returning partitions are assigned anew.
3. `onPartitionsAssigned` runs before delivery. Initialize state or seek here.

Inside `onPartitionsLost`, the lost partitions are absent from `assignment()`.
A partition can return in `onPartitionsAssigned` later in the same poll.
During assignment and revocation, `assignment()` includes the reported partitions.

Poll or close calls the listener on your thread without a reserved loan.
You can inspect state, pause, seek or commit, including a transaction block.
Do not poll, subscribe or close inside a callback. Heartbeats continue during
poll callbacks, but the poll deadline includes your work.

Callback errors escape unchanged. Only assignment can be retried. Successful
writes stand. Loss and revocation only apply to partitions whose assignment
callback started. After a change during a callback, poll can return empty
and report the change next time. A failed commit in a loss callback cannot
revive old batches.

Close from another thread stops a waiting poll, waits for active code and
checks ownership before revoking remaining assignments on the closing thread.
If that check fails, close reports loss and propagates the error after trying
to leave. Timeout stops renewal and queues departure once active work ends.
Callbacks can be skipped. Discard state in `finally` and [retry close](production.md).
An unsuccessful leave expires by lease.

## Reading compacted topics

For [compacted topics](compaction.md), EARLIEST starts at the age floor
(zero without age expiry). A poll returns retained values and delete
markers in increasing partition offset order, then recent log messages.
Replaced records leave gaps. Both sources share the fetch limits.

You can ignore an empty batch. Skipped offsets require no acknowledgement.
The saved position can lag local progress until you commit a later record
or explicitly commit the empty batch once everything before it is done. A restart reads again from the saved
position. If the age floor has passed it, poll reports ExpiredMessagesException
even if the previous process saw no values there. With application effects,
use commit(batch, block) for nonempty batches in order. Such a block
advances only the partitions that delivered records. An empty interval
elsewhere can change hands without invalidating that work.

## Handling failures

| Signal | What to do |
|---|---|
| `ExpiredMessagesException` | Inspect `topicPartition` and the range `[from, until)`. A decision is required. See below. |
| `DataLossException` | The requested position exceeds the head. Check your seek target, failover and authoritative history before proceeding. |
| `CommitException` with `WriteOutcome.NOT_COMMITTED` | Discard outstanding batches and poll again. Includes a confirmed cancellation of the position update. |
| `CommitException` with `WriteOutcome.UNKNOWN` | Reconcile effects before replay. Poll resolves pending writes before delivery. A successor reaching the target cannot prove who committed. |
| Other `SQLException` | Includes standby reads, wrong isolation and repeated membership changes. Inspect SQLSTATE, connectivity, pool deadlines and grants before retrying. |
| Invalid arguments or concurrent use | Correct the caller. Use only assigned partitions for position, lag, pause and seek. |

On DELETE finish and save earlier outstanding batches in order before
seeking. Keep them across read transport errors. If you already dropped
them, reopen from saved positions and inspect the gap again. Never assume
the reported range includes uncommitted deliveries. After a rollback
or ownership change poll for the current gap. It may now include earlier uncommitted records. Stop, replay
retained history or deliberately skip with `seek(error.topicPartition, error.until)`.

On a compacted topic the range can include skipped offsets. A forgotten
delete marker can leave stale state. [Clear and restart](rebuilding.md#durable-state)
the affected partition atomically. Until resolved, expiry is reported again.

Inspect [saved progress and ownership](looking-inside.md#why-does-this-group-stand-still)
or read the [consumer protocol](internals/consuming.md).

## Saving results with the acknowledgement

The [order application](../examples/consumer/src/main/kotlin/example/Main.kt)
saves the states in the same transaction as the next position.

```kotlin
reader.commit(batch) { db ->
    db.prepareStatement("INSERT INTO history(state) VALUES (?)").use { insert ->
        for (state in states) {
            insert.setString(1, state)
            insert.executeUpdate()
        }
    }
}
```

Use this overload in delivery order, once per nonempty batch. An earlier
unacknowledged record on a partition in this batch makes the call fail.
Work on other partitions can still commit independently. A skipped
compacted interval can already be partly saved. An empty batch with only
new skips can run a block for those skips. An empty batch with no such
progress does nothing. The block does not run and earlier batches stay valid.

The consumer borrows one connection and runs the block on your thread.
Use that connection synchronously, including for publishing. Do not keep it or its statements. Do not
change transaction boundaries or settings, including through SQL.
Savepoints inside the block are allowed. Releasing or rolling back your
own savepoint leaves the rest of the transaction intact.

Block errors roll back the transaction and reach you unchanged. Driver
exceptions can include row details. After rollback or lost ownership
discard outstanding batches and poll again. The library resolves a lost
reply like an ordinary commit and never retries a block. For `UNKNOWN`,
check your durable receipt before repeating work.
Only changes in this transaction are atomic with progress.
An explicit SQL COMMIT can commit effects independently. The consumer
refuses to acknowledge an ended transaction. Close it outside the block.

## Local progress

`assignment()` returns the last observed set of `TopicPartition` values,
empty after subscription until the first assignment. Before subscribing,
these local calls throw `IllegalStateException`. `position(p)` is the next
local offset. `committed(p)` is the last observed saved position.
`currentLag(p)` subtracts position from the last observed head. This can include gaps or be negative after a seek.
All three require an assigned partition. They never wait for a timed-out
read or prove continued ownership. Unlike a Kafka committed-offset query,
`committed(p)` does not consult the server.

`isCaughtUp(p)` tests [rebuild readiness](rebuilding.md#what-ready-means)
locally. It returns false for unassigned or time-based partitions.
`isCaughtUp()` requires at least one assigned compacted partition and checks
all of them. Both reject a subscription without a compacted topic.
A pending recovery or a staged gap can make even an unaffected partition
report false. After a reset, poll to refresh the rebuild bounds.

## Seeking a collection

Unlike Kafka's local seek, a seek here **saves immediately** and
invalidates outstanding batches across the subscription. Outstanding
records on unselected partitions will be replayed. An empty collection
is invalid. Pass a nonempty `assignment()` to select all assigned partitions.

`seek(p, offset)` sets a nonnegative next offset.
`seekToBeginning` and `seekToEnd` sample and save the retention floor or
exclusive head for one assigned partition or a nonempty collection. Each
distinct partition advances its generation once in the same atomic write,
even at an unchanged offset. This lets recovery identify a stored seek
after a lost reply. The block form of `seekToBeginning` runs once under
the commit block rules above.

## Pausing partitions

Call pause(partitions) and resume(partitions) with assigned partitions.
They are local, idempotent operations even while a timed-out read finishes. paused() returns an immutable set.
Continue polling even when all partitions are paused. No paused records
are delivered. Membership, last observed heads and transfers still advance.
A new assignment starts unpaused. A partition that stays assigned
can remain paused through a transfer elsewhere. These methods also work in callbacks.

The consumer keeps buffered suffixes up to fetchMaxBytes in total for
paused partitions, in addition to its active fetch. Larger suffixes can
be fetched again. A retained compacted suffix drains locally from the original snapshot.
The next fetch checks validity from its end. Handle an expired rebuild in the usual way.

## Offsets

beginningOffsets(partitions) and endOffsets(partitions) return maps in one
query per nonempty collection, even before subscription. Beginning is the
first retained log offset or head for an empty time-based partition.
For compacted topics it is the age floor. End is the next offset to be
published. Neither lookup moves the consumer or refreshes its local lag.

### Starting at a time

offsetsForTimes(timestampsToSearch) finds the first retained message at or
after a time for each given partition, or null if there is none. It takes one
query for all of them, assigned or not, and moves nothing. Seek to the result.
For an `Instant` named `target`, use this callback to replay on every assignment.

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

Asking for the ends first makes sure that no message arriving in between is
skipped. The callback runs on every assignment, so a partition that changes
its owner goes back again. Use it where reading twice is harmless, or remember
which partitions have started.

See [append time and clock changes](looking-inside.md#what-came-in-last-or-at-three-oclock)
before choosing a search window.
