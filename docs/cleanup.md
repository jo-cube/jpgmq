# Cleanup

Opening a publisher or subscribing a consumer starts cleanup for every
topic in the database, including new ones. Keep handles open.
Short commands may finish before the first check. Run `Maintenance` in a
long-lived process if needed. Without workers, retention and compaction stop.

Automatic checks start after a random one to five seconds. Idle checks
are four to six seconds apart, or sooner for a known retry or turn.

One virtual thread shares each DataSource object within a loaded copy of
the library. Different wrappers, application class loaders and processes
can run independent workers. PostgreSQL admits one automatic pass at
a time per database. Workers that find another pass running or the database
resting return their loans. Only the worker that ran the last automatic
pass follows the rest or wakes early for a scheduled check.

See [pool sizing and shutdown](production.md) for checkout and close limits.

Set `automaticCleanup = false` in PublisherConfig or ConsumerConfig to
exclude that handle. To use a separate pool, role or process, disable it
on **every** foreground handle and keep a Maintenance(pool) open there.
The oldest open Maintenance on the same pool takes over at the next step.
Closing it hands control to the next one or resumes automatic scheduling.
Maintenance starts immediately and runs consecutive steps while busy.
Choose its idle interval, cancellation limit and pass target in
[MaintenanceConfig](production.md#settings).

Maintenance on a separate pool can work alongside automatic cleanup,
even during its rest. Each pass skips topics another worker is cleaning.
Use this for more throughput across topics, or to give cleanup its own
connection budget.

## Sharing a busy pool

Automatic cleanup aims for 250 ms of database work and requests cancellation
after two seconds. Cleanup disables PostgreSQL just-in-time compilation
for its short calls. The application needs no special settings.
The first fold targets 1,000 messages and the first expiry targets
1,000 keys. Each budget can double after a fast pass. A single whole
log row always fits.

The database normally rests for ten times the server work time, at least
one millisecond and at most 20 seconds. A rest deadline farther ahead
than this is ignored, for example after a clock correction. After each
fold the worker counts outstanding offsets across that topic, including
new arrivals. Growth shortens its rest in
steps from 10 to 5, 2, 1, ½ and ¼ times the pass. The shorter rest holds
until the number left fits the estimated budget of a full pass, even
when the last partition had fewer messages. With many busy topics about one full
pass per topic can wait before the rest gets shorter. The shortest rest among
active, recently folding topics wins. A sleeping, blocked or failing
topic drops out. If no worker can fold it, its influence expires after
20 seconds. DELETE needs no offset feedback.
Emptying one table removes all its messages in one pass however full it is.

At the shortest rest, cleanup can use about four fifths of a connection's
time. On a pool of one, publishers and consumers can queue behind it.
A physical row, locks, checkout, cancellation or commit can exceed
the target. Allow extra room for consumer heartbeat renewal and check latency
on your own network.

A worker without EXECUTE on `jpgmq.maintain` warns and retries every
four to six minutes. Grant [both procedures](production.md#database-rights)
or move cleanup to another pool. Other connection failures
retry after an idle wait. Cleanup errors stay in the worker. A stopped
worker leaves data in place.

## Retention and monitoring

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
SELECT topic, work, pending, overdue_since, status, looked_at, last_attempt,
       blocked_on, last_error, retry_at
FROM jpgmq.cleanup
WHERE overdue_since IS NOT NULL OR last_error IS NOT NULL
ORDER BY overdue_since;
```

Use this query from an external monitor even when no process is running.
[Observability](observability.md) has alerts for it and the metrics of the cleaner.
Pending counts uncompacted offsets or, for DELETE, offsets in the active
head segments. Work names the earliest known deadline, including scheduled
work. The rotation alert clock starts with the first append in a segment.
Cleanup can turn it sooner, including immediately after a long quiet
period. The view uses recorded expiry deadlines and time-based turns.
A size-triggered turn or newly due key expiry may need a scan to become
visible.

- `looked_at` records a worker check anywhere in the database, refreshed
  about once a minute when idle. `no recent worker` means work is due and
  there has been no such check for five minutes.
- `last_attempt` is specific to a topic. `no progress` means workers are
  checking the database but this topic has been overdue for at least five
  minutes without a recent attempt. Check table ownership and locks.
- One worker logs failures and work overdue by five minutes on a shared
  five-minute schedule. A separate request reads the report after the
  pass commits. If that request fails, the work stands and the next
  report waits for the next interval. An unreachable database can only
  be reported by the client. With no workers, use an external alert on the view.

Check for a publisher holding the named partition or a reader holding
the named table. Finish long transactions and check disk headroom. A
full time-based ring waits for the oldest segment to age out. Publishing continues
in the current table. A failed step rolls back and retries with increasing delays.
Read the SQLSTATE and primary message in `last_error` or the worker warning.
PostgreSQL detail can quote a row. Only enable debug logging where full
exceptions can be stored safely.
Check connectivity if the database cannot record the error. Never truncate a table or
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
Marker and age expiry retry independently. A failed partition waits while
others continue. A cancelled DELETE step gives the next topic a turn.
A cancelled fold rolls back, halves its work limit and retries after
backoff on that partition. If the floor is locked, the worker records
the retry on the topic.

`last_error` shows up to three outstanding errors and counts the rest.
Non-cancellation errors come first, then the most repeated errors within each group.
A cancelled retry leaves the original error visible. One or two cancellations
(`57014`) of the same work appear here without a warning. A third consecutive
cancellation or any other error marks the topic `failing` immediately. Check
fold_error, fold_failures and fold_retry_at in jpgmq.compaction. If even one row cannot finish, check locks and timeouts.
