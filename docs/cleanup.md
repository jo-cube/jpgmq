# Cleanup

Keep a Maintenance(pool) handle open for the lifetime of the application.
Construction starts the worker. Multiple processes may each run one.
Close the handle before closing the pool. close() waits up to 30 seconds.
If close(timeout) times out, fix the connection or statement delay and
call close again. A stopped worker leaves data in place.

The default idle interval is five seconds. Set a shorter `MaintenanceConfig { interval = Duration.ofSeconds(1) }` for short retention periods. At idle each worker
makes about 12 single-statement checks per minute, returns the connection
between checks and changes no time-based rows. Only use the writable primary with
either auto-commit setting, READ COMMITTED and bounded pool and socket waits.
The [request timeout](production.md) applies to each maintenance statement.
An uncaught cancellation makes the worker wait one idle interval.
A cancelled compaction step can instead record its retry on the topic.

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
SELECT name, first_segment, write_segment, blocked_on, blocked_since,
       attempts, last_error, failures, next_run
FROM jpgmq.topics;
```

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
