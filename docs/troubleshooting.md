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

Try the whole batch first. For a known bad order throw `InvalidOrder`.
That rolls back the batch. Poll again. On retry wrap each record in
a savepoint. In [the complete loop](../examples/consumer/src/main/kotlin/example/Forward.kt)
`handle` and `putAside` both use the consumer’s connection.

```kotlin
val before = db.setSavepoint()
try {
    handle(db, record)
} catch (bad: InvalidOrder) {
    db.rollback(before)
    putAside(db, record, bad)
}
db.releaseSavepoint(before)
```

Save the topic, partition, offset, data and reason in your own table.
`message_at` only works while the record remains. Let temporary errors,
lost connections and failures to put a record aside escape the block.
The table and position commit together. **Later messages for that key
can overtake this one.** If order is essential, stop and fix the cause
before retention removes the backlog.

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
