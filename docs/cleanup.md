# Cleanup

Keep a publisher open or a consumer subscribed. By default either starts
cleanup for **all topics**, including future ones. Short commands may
finish before the first check. Without a worker, old messages stay in
the log and cleanup stops combining records by key (compaction).
[Monitor from outside](observability.md#the-whole-database) even when no
application runs.

## Give cleanup its own pool

Set `automaticCleanup = false` on every publisher and consumer and keep
`Maintenance(pool)` open on the dedicated pool. Grant [both procedures](production.md#database-rights).
If the role lacks EXECUTE on `jpgmq.maintain`, the worker warns and
retries every four to six minutes. For other connection failures it
waits one idle interval before retrying. Check the logs. Cleanup errors
do not propagate to your publish or poll call.

One worker serves each DataSource object per loaded copy of jpgmq.
If you open several `Maintenance` instances, the worker uses the oldest
instance’s settings from the next step. Close it to pass control to
the next instance or restore automatic checks. `Maintenance` starts
immediately and runs again while work remains. Different pools, wrappers,
class loaders and processes can have independent workers.

## Sharing a busy pool

[Reserve a connection](production.md#size-the-pool) for cleanup.
Only one automatic cleanup step runs per database at a time. A
`Maintenance` worker on a different pool can run between automatic
checks or alongside another worker on a different topic.
More workers cannot split one topic and may slow a saturated server.

Automatic checks start after 1–5 seconds, then every 4–6 seconds when
idle or earlier for known deadlines. Delayed, disabled or reset
PostgreSQL statistics can delay discovery of new work by up to an
hour plus the check interval. The automatic worker aims to finish a step
in 250 ms and requests cancellation after two seconds.
Processing a whole row, waiting for a lock or connection, cancelling a
statement or committing can take longer. Busy cleanup can occupy about 80% of a connection.
See [scheduling](internals/storage.md#cleanup-scheduling-and-inspection).

## Retention and monitoring

A topic stores consecutive stretches of writes in reusable tables called
segments. When cleanup directs new writes to another table, it closes
the previous segment. On `DELETE`, retention starts at **closure**.
Budget space for the time it took to fill the table too. With normal
rotation add 1 / (segments − 2) of the retention period, about 17% or
28 hours for seven days with eight tables.

More tables increase catalog, planning and lock costs. Once all are in
use, cleanup waits for the oldest to expire. Writers keep using the
current table. Worker outages, slow commits, locks and waits extend retention.
Clock jumps can delay cleanup or cause early expiry. Slow consumers do
not prevent deletion.

Check [status and work](troubleshooting.md#disk-use-or-a-table-keeps-growing).
Failed steps roll back and retry after increasing delays. Other partitions can
continue. Check the SQLSTATE in `last_error`. It lists up to three errors
and counts the rest. Errors other than cancellations come first, then
the most frequent errors. A cancelled retry
preserves the original error. Two consecutive cancellations (`57014`)
of the same work can appear without warning. The third or any other
error marks the topic failing. Check `fold_failures` and `fold_retry_at`
in `jpgmq.compaction`.

Every five minutes one worker reports failures and work overdue by five
minutes. If reporting fails, committed work stands. The worker tries
again at the next interval. Only clients can report an unreachable database.
Enable debug logs only where full exceptions including row data are safe.
