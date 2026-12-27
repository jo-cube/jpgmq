# When something is wrong

## My consumer is behind

Read [`jpgmq.consumer_lag`](looking-inside.md#who-owns-each-partition)
twice, a minute apart. Compare `position` and `head` by partition.
`distance` counts offsets, including gaps. If `position < first_offset`,
[handle expiry](consuming.md#handling-failures) first.

| What changed? | What to do |
|---|---|
| Position stands still | No owner or expired lease? Check subscriptions, polling, pool waits and heartbeats. `next_member_id` means a handover. If the lease advances, check commits, rollbacks and the record at `position` with `message_at`. |
| All partitions move but fall behind | Measure handler and commit time. Batch SQL, raise `maxPollRecords` within `maxPollInterval` or add members up to the partition count. On distant links try larger fetches. |
| One partition falls behind | Check for one busy key or a slow handler. More readers cannot split that partition. Batch its work or redistribute keys if ordering permits. |

## A message always fails

If later orders must wait for this one, stop and fix it before retention
removes the backlog. Otherwise use `processOrders` in
[Kotlin](../examples/consumer/src/main/kotlin/example/Forward.kt) or
[Java](../examples/consumer/src/main/java/example/Forward.java). Both let
**later orders for the same key overtake the failed one**.

Create this application table once. Give the worker INSERT and restrict
who can read it. The example uses one group and needs no headers.

```sql
CREATE TABLE rejected_orders (
    topic_id bigint, part integer, source_offset bigint,
    key_bytes bytea, value_bytes bytea, reason text NOT NULL,
    PRIMARY KEY (topic_id, part, source_offset)
);
```

1. Supply a new consumer, the orders topic, a stop flag and a handler.
   Use only `db` for SQL. Report invalid UTF-8 with
   `decodeToString(throwOnInvalidSequence = true)` in Kotlin or
   `UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes))` in Java.
   Throw `InvalidOrder` (`Forward.InvalidOrder` in Java) for a business rule.
2. The loop tries the batch in one transaction. A handler failure from bad
   text, a bad number, `InvalidOrder` or SQLSTATE class 22 (data) or 23
   (constraint) rolls it back. Let JDBC report the error at the offending
   statement. A constraint deferred until commit cannot identify one order.
3. The loop polls again. This time it sets a savepoint before each order.
   If a handler reports one of those errors, the loop undoes that order’s
   SQL and calls `putAside` to store its original bytes, source and reason.
   Good results, rejected rows and the next position commit together.

Connection failures (08), transaction rollbacks such as serialization
failures (40), resource shortages (53), cancellations and shutdowns (57)
can clear without changing the order, so retry the transaction and never
set the order aside for them. A failed savepoint or insert also aborts
the batch. Investigate repeated retries. **Watch `rejected_orders`**.
A bug in the handler can cause a class 23 error on every order.

To try one again, fix the cause, then process the saved bytes and delete
that row in one transaction. Take the row lock first if several workers
can retry it. The original may already have expired from `message_at`.

## The result is UNKNOWN

**After `CommitException` discard outstanding batches and poll again.**
The next poll resolves pending writes before delivery. SQL on the
supplied connection committed if and only if its position did. Never run
the old block yourself. External actions can repeat.

**After `PublicationException` the message may already be stored.**
A retry can duplicate it. [Use a stable ID](publishing.md#when-publication-fails)
or the row written in the same transaction.

## Disk use or a table keeps growing

Check [deadlines and sizes](looking-inside.md#how-much-is-stored).
If cleanup is current, compare retained history and key count with disk
use. Look for [old transactions](production.md#long-transactions), delayed
vacuum, replication slots holding WAL and database clock changes.
Never truncate a table or change a floor by hand.

Read `jpgmq.cleanup.status` first. `looked_at` tracks checks anywhere
in the database, refreshed about once a minute when idle.
`last_attempt` belongs to this topic.

| `status` | Check and act |
|---|---|
| `idle` | No known work due. Check retention and worker availability. |
| `pending` | Work is due. Watch the next attempts and backlog. |
| `blocked` | Check `blocked_on` for a publisher holding a partition or a reader holding a table. Finish the transaction. |
| `no recent worker` | Work due and no database check for five minutes. Start a [worker](cleanup.md) and check grants and connectivity. |
| `no progress` | Checks continue but work is five minutes overdue without a recent attempt. Check ownership and locks. |
| `failing` | Read `last_error` and `retry_at`. Fix the reported failure. Check disk space, timeouts and partition errors. |

`work` names the earliest known deadline, even a future one. Null means
none known. A scan may first need to discover size or key expiry.

| `work` | Next step |
|---|---|
| `rotate` | Open another log segment. Check for busy partitions. |
| `move heads` | Move writers to the new segment. Finish blocking writes. |
| `compact` | Combine closed records by key. Check `jpgmq.compaction.fold_error`, lag and the per-pass limit `jpgmq.topics.pass_limit`. |
| `empty segment` | Wait for retention or folding, then free the oldest table. Check locks. |
| `expire keys` | Remove old markers or values. Check marker and age limits. |
| `retry lock` | Resolve the blocker in `blocked_on`. |
| `retry` | Correct the error before the scheduled retry. |

## Several instances of one service

Give all instances the same `groupId`. For one topic choose at least as many partitions as
the maximum workers you want busy. Extra members wait idle. Partition
count is fixed. All instances with owner rights can run `initialize` and
`createTopic` at startup. A different definition fails. With
[separate roles](production.md#database-rights) run setup once and let
each instance call `openTopic`.

## A new version

Check the release’s schema, grants and supported versions first. Test
on a restored copy. Back up before upgrading. Run the new
`Jpgmq.initialize` as owner, apply required grants, then roll out readers
and writers. Mix versions only where compatibility is documented. Wait
for every client before enabling new topic settings.

This pre-release checkout expects an empty database for a new installation.
On a history mismatch stop and use the matching build. Never repair or
baseline over the mismatch. Check [startup permissions and timeouts](production.md#startup).
