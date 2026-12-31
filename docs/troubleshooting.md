# When something is wrong

## My consumer is behind

Use the monitoring login. The [application grants](production.md#database-rights)
alone do not let you read `jpgmq.consumer_lag`. Run the
[lag query](looking-inside.md#who-owns-each-partition) twice, one minute
apart. Compare `position` (the next offset saved by the group) with
`head` (the next offset a writer will use). `distance` counts offsets,
including holes left by compaction. If `position < first_offset`,
[handle expiry](consuming.md#handling-failures) first.

| What changed? | What to do |
|---|---|
| Position stands still | Check the owner and its lease below. If the lease advances, check commits, rollbacks and [the message at `position`](looking-inside.md#what-happened-to-this-offset). |
| All partitions move but fall behind | Measure handler and commit time. Batch SQL work. Raise `maxPollRecords` only if processing still fits in `maxPollInterval`. Add readers up to the partition count. On distant links try increasing `fetchMaxBytes`. |
| One partition falls behind | Check for one busy key or a slow handler. More readers cannot split that partition. Batch its work or redistribute keys if ordering permits. |

No rows means there is no saved assignment matching your filter.
Check the database and names, whether the first poll joined the group
and whether someone deleted it. A caught-up group still has rows.

No `member_id` means no owner. Check that the service is running,
subscribed and polling. `lease_until` is when the reader’s right to keep
reading expires. If it stops advancing, check for
heartbeat errors and waits for pool connections. A heartbeat is the
reader’s periodic request to renew its lease. A `next_member_id` means a
transfer to that reader is pending. Have the current owner finish,
commit and poll so the next reader can start.

## Poll slows down after cleanup on 0.1.0-alpha.2

If lag grows suddenly and polls time out with SQLSTATE `57014`, run this
query twice a few seconds apart while the consumer is behind.

```sql
SELECT relname, n_live_tup, seq_scan, seq_tup_read
FROM pg_stat_user_tables
WHERE schemaname = 'jpgmq' AND relname ~ '^log_[0-9]+_[0-9]+$'
ORDER BY seq_tup_read DESC;
```

A segment sampled while empty can keep a plan that scans it for each
row returned. Watch for `seq_tup_read` increasing by many times the
segment's row count while few messages are delivered. The counters
include other queries too. Ask the owner to run `ANALYZE` on the
affected **refilled** table using its qualified name, for example
`ANALYZE jpgmq.log_1_0`. This refreshes the plan until the problem
recurs. Until you upgrade, a dedicated consumer pool can also set
`enable_seqscan=off` and `enable_bitmapscan=off` at connection startup.
These settings affect every query on that connection. Keep them out
of shared pools and transaction-pooling proxies.

## A message always fails

If later orders must wait for this one, stop and fix it before retention
removes the backlog. The README service loop retries a bad order forever
if publishing it keeps throwing an SQL exception. To let later orders pass, use `processOrders` in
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

1. Pass an unsubscribed consumer and an `AtomicBoolean` stop flag.
   Have your handler call `handle(db, record.key, record.value)` as in
   [CheckOrders.kt](../examples/consumer/src/main/kotlin/example/CheckOrders.kt).
   In Java use `(db, r) -> handle(db, r.getKey(), r.getValue())`.
   Use only `db` for SQL. Report invalid UTF-8 with
   `decodeToString(throwOnInvalidSequence = true)` in Kotlin or
   `UTF_8.newDecoder().decode(ByteBuffer.wrap(bytes))` in Java.
   Throw `InvalidOrder` (`Forward.InvalidOrder` in Java) for a business rule.
2. The loop tries the batch in one transaction. A handler failure from bad
   text, a bad number (`NumberFormatException`), `InvalidOrder` or SQLSTATE class 22 (data) or 23
   (constraint) rolls it back. So does a `PublicationException` caused by
   `IllegalArgumentException`, such as an oversized message. A constraint
   checked only at commit ends the worker because it cannot identify the order.
   Other unexpected handler exceptions also end it. Translate a JSON parser’s
   malformed-input error to `InvalidOrder` if you want to reject that order.
3. The loop polls again. This time it sets a savepoint before each order.
   If a handler reports one of those errors, the loop undoes that order’s
   SQL and calls `putAside` to store its original bytes, source and reason.
   Good results, rejected rows and the next position commit together.
   On replay the primary key keeps an existing rejection unchanged.

`CommitException` and `PublicationException` both extend `SQLException`.
Connection failures (08), transaction rollbacks such as serialization
failures (40), resource shortages (53), cancellations and shutdowns (57)
can clear without changing the order, so the loop polls again without
setting the order aside. Failure to restore a savepoint or write `rejected_orders`
also aborts the batch. If rollback to a savepoint fails, the connection
error carries the bad order as a suppressed exception. Investigate repeated retries. **Watch `rejected_orders`**.
A bug in the handler can cause a class 23 error on every order. Alert
when rejections rise.

After fixing the cause, grant the retry worker SELECT and DELETE on
`rejected_orders` as well as the handler’s usual rights. Call
`retryOrder(pool, topicId, partition, offset, ::handle)` or
`Forward.retryOrder(pool, topicId, partition, offset, Shop::handle)`.
Both examples use `DELETE … RETURNING` to lock the row and pass the saved
bytes to the same handler in one transaction. Failure rolls back the
deletion. A second worker finds nothing if the first committed.
The [original message](looking-inside.md#what-happened-to-this-offset)
may already have expired.

## The result is UNKNOWN

**After `CommitException` discard outstanding batches and poll again.**
The next poll resolves pending writes before delivery. SQL on the
supplied connection committed if and only if its position did. Never run
the old block yourself. External actions can repeat.

**After `PublicationException` with `UNKNOWN` the message may already be
stored.** A retry can duplicate it. [Use a stable ID](publishing.md#when-publication-fails)
so readers can recognize repeats.

**If your own `db.commit()` loses its reply**, JDBC can throw a plain
`SQLException` with no outcome. On a fresh connection [retry the transaction
with the same unique order number](publishing.md#if-your-commit-loses-its-reply).
Publish only if you inserted the order this time.

## Disk use or a table keeps growing

First identify the topic. For `jpgmq.log_3` or its child `log_3_0` run
`SELECT name FROM jpgmq.topics WHERE id = 3`. Check [sizes and deadlines](looking-inside.md#how-much-is-stored)
with a monitoring login. An empty list of overdue topics and errors is
normal. Remove the filter to see scheduled work.

The usual explanation on `DELETE` is retention. Cleanup removes a whole
segment (a log table) only after **seven days by default from its
closure**. Budget for [the time the segment was open](cleanup.md#retention-and-monitoring)
too. [Shortening retention](production.md#changing-and-removing)
can remove unread history. Never truncate a table or edit the first
retained offset by hand.

If cleanup is current, compare retained history and key count with disk
use. Check [old transactions](production.md#long-transactions), delayed
vacuum, replication slots holding WAL and database clock changes.

In `jpgmq.cleanup`, `looked_at` records checks anywhere in this database.
It refreshes about once a minute when idle. `last_attempt` belongs to this
topic. Start with `status`.

| `status` | Check and act |
|---|---|
| `idle` | No known work due. Check retention and worker availability. |
| `pending` | Work is due. Watch the next attempts and backlog. |
| `blocked` | Check `blocked_on` for a publisher holding a partition or a reader holding a table. Ask its owner to finish the transaction. |
| `no recent worker` | Work is due with no database check for five minutes. Start a [worker](cleanup.md) and check grants and connectivity. |
| `no progress` | Checks continue but work is five minutes overdue without a recent attempt. Check ownership and locks. |
| `failing` | Read `last_error` and `retry_at`. Fix the reported failure. Check disk space, timeouts and partition errors. |

**Cleanup does this work automatically. Usually you need do nothing.**
`work` names the earliest known deadline, even one in the future. Null
means none is known yet. A scan may first need to discover the size of
the log or when a key expires.

| `work` | What cleanup does | If progress stops |
|---|---|---|
| `rotate` | Opens another segment. | Look for busy partitions. |
| `move heads` | Directs new writes to the new segment. | Find the transaction holding up the switch. |
| `compact` | Keeps the latest changes per key from closed segments. | Check lag, `jpgmq.compaction.fold_error` and the per-pass limit `jpgmq.topics.pass_limit`. |
| `empty segment` | Empties the oldest table for reuse after retention or compaction permits it. | Check expiry dates, compaction and locks held by readers. |
| `expire keys` | Removes old values or delete markers (null values that tell readers to remove a key). | Check age and marker retention. |
| `retry lock` | Tries the lock again. | Find the blocker in `blocked_on`. |
| `retry` | Repeats a failed step. | Fix `last_error` before `retry_at`. |

In [cleanup metrics](observability.md), `rotate` becomes `turn`, `move heads`
becomes `move`, `compact` becomes `fold` and `empty segment` becomes `empty`.
For `expire keys` look for `expire_markers` or `expire_age`. A retry reports
the operation it attempted.

## Several instances of one service

For three instances sharing orders use the same `groupId` on all three.
Count **consumers**, including multiple consumers per instance. With two
per instance choose at least six partitions to keep all six busy on one
topic. Extra members wait idle. [Partition count is fixed](production.md#changing-and-removing).
To give every instance a full copy, give each its own group.

Instances with schema owner rights can all run `initialize` and
`createTopic` at startup. A different definition fails. With
[separate roles](production.md#database-rights) run setup once and let
each instance call `openTopic`.

## A new version

**There is no upgrade from 0.1.0-alpha.1.** It shipped with a different
V1 migration. Preserve the old database and start alpha.2 with an empty
`jpgmq` schema in another database. Never repair or baseline over a
Flyway history mismatch.

From 0.1.0-alpha.2 onward, `Jpgmq.initialize` applies schema upgrades
automatically, preserving messages, group positions and cleanup state.
The API can change until 1.0. For a rolling upgrade between supported
releases, follow these steps.

1. Check the release notes for the oldest version that may run alongside
   the new one. Review schema changes and grants, test on a restored copy
   and back up before upgrading.
2. Run the new `Jpgmq.initialize` as [schema owner](production.md#startup)
   before starting new readers and writers. A setup job or any new instance
   with owner rights can do this. Concurrent starts wait their turn.
   Supported old instances may keep working during migration and rollout.
   If one restarts and calls its older `initialize`, Flyway can warn that
   the schema is newer than its migrations. This warning alone allows
   startup. A failed validation still requires investigation.
3. Apply required grants and roll out the new clients. Enable new topic
   settings only after **every** reader and writer supports them.
