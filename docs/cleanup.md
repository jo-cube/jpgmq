# Cleanup

Keep a publisher open or a consumer subscribed. By default either starts
cleanup for **all topics**, including future ones. Short commands may
finish before the first check. Without workers, expiry and compaction stop.
[Monitor from outside](observability.md#the-whole-database) even when no
application runs.

## Give cleanup its own pool

Set `automaticCleanup = false` on every publisher and consumer and keep
`Maintenance(pool)` open on the dedicated pool. Grant [both procedures](production.md#database-rights).
Missing EXECUTE on `jpgmq.maintain` causes a warning and a retry every
four to six minutes. Other connection failures retry after an idle wait.
Cleanup errors stay in the worker.

One worker serves each DataSource object per loaded copy of jpgmq.
The oldest open Maintenance takes control at the next step. Closing it
hands control to the next or restores automatic checks. Maintenance
starts immediately and repeats while busy. Different pools, wrappers,
class loaders and processes can have independent workers.

## Sharing a busy pool

Allow [pool space](production.md) for cleanup. One automatic pass runs
per database at a time. Maintenance on another pool can work during
automatic rest or alongside another worker on a different topic.
More workers cannot split one topic and may slow a saturated server.

Automatic checks start after 1–5 seconds, then every 4–6 seconds when
idle or earlier for known deadlines. Delayed, disabled or reset
statistics can add up to an hour plus the check interval before new
work is found. Automatic work targets 250 ms and requests cancellation
after two seconds. A whole row, locks, checkout, cancellation or commit
can take longer. Busy cleanup can occupy about 80% of a connection.
See [scheduling](internals/storage.md#cleanup-scheduling-and-inspection).

## Retention and monitoring

Budget `DELETE` space from segment **closure**. With normal rotation,
allow an extra 1 / (segments − 2), about 17% or 28 hours for seven days
with eight tables. More tables increase catalog, planning and lock costs.
Each segment has a table. Once all are in use, cleanup waits for
the oldest to expire. Writes continue in the current table. Worker outages, slow commits, locks and waits extend retention.
Clock jumps can delay cleanup or cause early expiry. Slow consumers do
not prevent deletion.

Check [status and work](troubleshooting.md#disk-use-or-a-table-keeps-growing).
Failed steps roll back and retry after increasing delays. Other partitions can
continue. Read the SQLSTATE in `last_error`. It shows up to three errors and counts the rest,
prioritizing non-cancellations then repeat counts. A cancelled retry
preserves the original error. Two consecutive cancellations (`57014`)
of the same work can appear without warning. The third or any other
error marks the topic failing. Check `fold_failures` and `fold_retry_at`
in `jpgmq.compaction`.

Every five minutes one worker reports failures and work overdue by five
minutes. A failed report leaves committed work intact and waits until
the next interval. Only clients can report an unreachable database.
Enable debug logs only where full exceptions including row data are safe.
