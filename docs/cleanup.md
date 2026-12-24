# Cleanup

You do not have to do anything. Open a Publisher or subscribe a Consumer
and jpgmq looks after all topics in that database, including new ones.
Keep the handles open while the application runs. The first automatic
check waits a random one to five seconds. Idle checks are four to six
seconds apart. A short command can finish without a check.

One virtual thread shares each DataSource object within a loaded copy of
the library. Different wrappers, application class loaders and processes
can run independent workers. PostgreSQL serializes steps per topic and
skips busy topics. Close all handles before closing the pool. The last
close interrupts a worker waiting to borrow, then joins it. An active pass
returns its connection first. Use an interruptible pool and finite connect
and checkout timeouts. A DataSource that ignores interrupts can delay close. If a close times out, keep the pool
open and call close again to finish waiting.

Set `automaticCleanup = false` in PublisherConfig or ConsumerConfig to
exclude that handle. To use a separate pool, role or process, disable it
on **every** foreground handle and keep a Maintenance(pool) open there.
The oldest open Maintenance on the same pool takes over at the next step.
Closing it hands control to the next one or resumes automatic scheduling.
Maintenance starts immediately, runs consecutive steps while busy and
checks every five seconds when idle. Its interval and requestTimeout
default to five and thirty seconds. Its passTarget defaults to one quarter
of requestTimeout, rounded down to whole milliseconds with a minimum of one.

Automatic cleanup targets 250 ms of database work with a separate two-second
statement timeout. It returns the connection and rests ten times as long
as the pass took, at least one millisecond. If outstanding offsets after a
fold exceed the previous sample for that topic, the worker halves the rest multiplier
with integer division (10, 5, 2, 1) down to one. The next non-growing
sample restores ten. This shares a busy connection but
cannot guarantee a latency bound. A single physical row, locks, checkout,
cancellation or commit can exceed the target. A dedicated pool is useful
for sustained backlogs and short consumer sessions.

Only use a writable primary at READ COMMITTED with bounded pool and socket
waits. Both auto-commit settings work. See [pool sizes and grants](production.md).
If permission is denied the worker warns once and retries every four to six
minutes. Grant cleanup access or move the work to another pool. Other
database failures retry after an idle wait. Cleanup errors stay in the
worker. A stopped worker leaves data in place.

For DELETE, retention defaults to seven days. It is measured from segment closure.
Set `segments` at topic creation to choose the number of physical
tables (3 to 32,767, subject to server resources). At normal cadence
the extra retention fraction is 1 / (segments − 2). More tables mean
more catalog, planning and lock overhead. With the default eight tables, a segment normally stays open for one
sixth of that period. Records can stay up to about 17% longer than
requested (28 extra hours for seven days). Commit delays, pool waits, lock contention, scan intervals and
worker downtime can extend retention further. Database clock jumps can
delay cleanup or cause early expiry. A slow consumer does not prevent
deletion. See [consumption errors](consuming.md#handling-failures).

Inspect the topic catalog when cleanup falls behind.

```sql
SELECT topic, work, pending, overdue_since, status, last_attempt,
       blocked_on, blocked_since, last_error, retry_at, next_run
FROM jpgmq.cleanup
WHERE overdue_since IS NOT NULL OR last_error IS NOT NULL
ORDER BY overdue_since;
```

Use this query from an external monitor even when no process is running.
Pending counts uncompacted offsets or, for DELETE, offsets in the active
head segments. Work names the earliest known deadline, including scheduled
work. A rotation deadline starts from segment opening and may predate its
first message. The view uses recorded expiry deadlines and time-based turns.
A size-triggered turn or newly due key expiry may need a scan to become
visible. No recent worker means this topic is overdue and has no attempt
in the last five minutes. This can include a worker waiting on a lock.
Running workers log overdue work older than five minutes and failures every
five minutes. A database outage can only be logged by the client.

Check for a publisher holding the named partition or a reader holding
the named table. Finish long transactions and check disk headroom. A
full time-based ring waits for the oldest segment to age out. Publishing continues
in the current table. A failed step rolls back and records a database
error for retry with increasing delays. Check connectivity and worker
logs if the database cannot record the error. Never truncate a table or
advance a segment by hand. See [storage](internals/storage.md).

## Keyed topics

The same worker handles both [compaction policies](compaction.md).
It alternates movement, folding, marker removal, age expiry and emptying,
cycling through partitions separately for each kind of data work. Only
the oldest closed segment can be emptied. It must be fully folded in every
partition. Query jpgmq.compaction to see progress and the remaining log.

A sleeping topic stores the active leaf's insert counter and a deadline.
The worker checks those hints in the catalog. A new insert normally wakes
the topic when PostgreSQL flushes statistics. With delayed, disabled or
reset statistics the fallback check doubles from a minute to an hour. Allow that delay plus the worker interval
to discover new work. Known turn, lag, retry and expiry deadlines can wake the topic earlier.
A cancelled fold rolls back, halves its work limit and retries after
backoff on that partition. Other partitions and expiry can continue. Check
fold_error, fold_failures and fold_retry_at in jpgmq.compaction. If even one row cannot finish, check locks and timeouts.
