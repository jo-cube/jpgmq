# Embedded storage maintenance

Use the application lifecycle, including in producer-only or consumer-only processes:

```kotlin
Jpgmq.start(dataSource, scope = applicationScope).use { maintenance ->
    val publisher = Publisher(dataSource, topic)
    // Or Consumer(dataSource, topic, group).use { ... }
    runApplication(publisher)
    // maintenance.isRunning, maintenance.lastFailure, maintenance.completedTasks
}
```

The scope is optional. `start` first runs PostgreSQL validation and Flyway
initialization, then returns a closeable `Maintenance` handle with one coroutine.
`initialize` remains migration-only for tools/tests; it starts no jobs. Applications
must retain/close a start handle to enable automatic storage maintenance. Neither
API closes the caller's DataSource. Closing one handle cancels only its own lifecycle,
not the supplied scope, other library instances, consumers, or producers. Close handles
before closing their source. There is no implicit producer/consumer reference counting.

## Scheduling and resource bounds

Each cycle discovers at most eight due topics by keyset pagination, probes metadata
and one tombstone-index prefix per compacted topic, and claims at most two topic passes.
Discovery is advisory: existing storage methods still recheck all eligibility/invariants.
One pass can provision/activate one successor, publish up to eight bounded compaction
jobs, reclaim one oldest window, expire at most 1,000 tombstones in one partition,
and prune one obsolete window with at most 1,000 of its boundary rows. Each compaction
job covers at most 10,000 source records / 8 MiB, retaining oversized-record progress.
Compaction yields between jobs after 250 ms or 32 MiB of source input, whichever
comes first; a single job may exceed these soft budgets. Each job retains its own
short transactions and renews the claim before starting. This amortizes scheduler
pacing without letting one topic consume an unbounded pass. Expired
bootstrap protections are invalidated through existing compaction/expiration entry
points, including on otherwise idle topics. No consumer-lag check gates reclamation.

Busy cycles that made progress wait 100 ms; idle cycles wait five seconds. A no-op
hint gets the idle delay, not an unbounded busy loop. Plain nonempty windows rotate
after `clamp(retention / 64, one hour, one day)`; unlimited plain topics use one day.
A 256 GiB total-relation backstop bounds individual plain windows. Compacted nonempty
windows rotate after fifteen minutes or 1 GiB, whichever is observed first, so sealed
input becomes available without excessive small-window DDL. Sizes include heap,
indexes and TOAST. Scheduling and in-flight writes can overshoot these targets.
The plain 256 GiB backstop deliberately trades coarser reclamation for fewer attached
children and less DDL. Reducing it to 64 GiB would quadruple size-triggered rotations:
the measured 1-KiB layout at 40K/s projects about 440 seven-day children rather than
110. This is a policy trade-off, not a validated 256 GiB detach/drop latency or storage
capacity claim. Capacity planning must allow for an active window and delayed cleanup.
Prepared successors are recovered even after interruption. Empty active
windows do not rotate; after sealing a low-volume window, its empty successor stays
idle until publishing resumes. Retention remains a minimum lifetime; rotation,
whole-window eligibility, and scheduling may delay expiration further.

Time-based plain rotation aims at about 25 children for one-day retention and 65
for seven-day retention, plus maintenance backlog. The byte backstop can exceed those
counts at high ingestion rates; it is not a 64-window cap. Whole-window retention can
keep a record for up to roughly retention plus one window interval before scheduling
lag. Unlimited plain history grows by at least one child per nonempty day and retains
all data. Compacted child count depends on compaction lag, bootstrap caps and actual
fold/reclaim capacity, not tombstone lifetime. Larger physical windows do not enlarge
the 10,000-record / 8 MiB compaction-job bounds.
Even with zero compaction lag, a low-volume compacted record can wait for the
fifteen-minute physical seal; configured lag starts at that seal, before scheduling
and bootstrap delays. Reads continue from the append log while folding is pending.

A partition scan cursor advances across cycles, so young/empty partitions do not
prevent checking later partitions. Completed passes persist it; idle probes advance
the local scan without metadata writes. Restart reloads the persisted position and
may repeat probes. Topic pagination and the two-pass limit preserve fairness under
backlog. A needed topic skipped by the pass budget retains its partition probe until
it is selected; discovery alone must not skip that partition. Limits/cadences are fixed policy, not a new configuration framework or a
promise that any publish rate can be compacted by one instance.

No connection/transaction survives a scheduler wait or application processing.
One worker usually uses one connection; concurrent detach uses two.
Allow pool capacity for two maintenance connections plus application traffic; a
one-connection pool cannot run concurrent detach.
There is no thread, timer, connection, or heartbeat loop per partition. Additional
instances can maintain unrelated topics concurrently.

## PostgreSQL authority and recovery

Each topic has one `maintenance_topics` row: owner UUID, monotonic generation,
database-time lease/deadline, next-run time, partition cursor, failure count/message.
Topic creation registers the row transactionally.
There are no generic tasks, payloads, queue tables, or session advisory locks.

Claims lock the selected row `FOR UPDATE SKIP LOCKED`, then use a fresh statement to
check due time/lease expiry and grant a 45-second lease. Another instance skips a
claimed topic. The worker renews before each storage entry point; expired leases
cannot revive. New work requires at least ten seconds of lease remaining.

Maintenance-owned connections pin the current claim with `FOR SHARE` at the start
of **every new transaction**, including after commit/rollback, then validate identity,
generation, and server time in a fresh statement. Authoritative metadata changes
therefore cannot commit under a replaced owner. An already validated transaction
may finish after its lease deadline; replacement waits/skips its lock until it ends.
The lock is not retained over unlocked compaction input preparation or scheduler
waits. Existing topic/controller/window/frontier locks retain their original roles.

Concurrent detach must still run outside a transaction, using the existing separately
pinned window-guard transaction. Autocommit operations recheck claim validity before
issuing SQL. An already authorized physical detach can finish or become pending
after a connection/claim failure: it only concerns a durably obsolete, explicitly
identified window. Existing DDL locks and detach/FINALIZE/drop recovery make this safe;
it cannot publish a new replay floor, reset progress, or mutate an active window.
Later transactional completion is fenced. Claims are not an exactly-once execution
guarantee; repeated preparation/cleanup remains idempotent/recoverable.

The worker caps its own statement timeout at five seconds, network timeout at fifteen
seconds, and transaction-local timeout at sixty seconds, preserving stricter caller
limits. These are ordinary session/JDBC settings, not server configuration changes.
On ordinary return the worker restores statement timeout, isolation, network timeout
and clean auto-commit state. If restoration fails, it attempts to abort the
connection before release.
The caller must still configure DataSource connection/pool-acquisition timeouts:
opaque blocking `getConnection()` cannot be bounded by JDBC settings applied afterward.

Close stops new work, sends statement cancellation before aborting borrowed connections,
joins the coroutine, and relinquishes claims by the instance's unique identity. This
also handles lost claim-commit replies. If the database is unavailable, leases expire;
paused transactions can delay takeover until the bounded transaction ends. Parent
scope cancellation performs the same cleanup, with blocked SQL subject to the timeouts.
Exceptions from work interrupted by either stop stay out of the caller's coroutine
exception handler and leave `lastFailure` unchanged. A database error just before
shutdown can also be absent from `lastFailure` if the worker observes the stop
during cleanup. A failed claim release during shutdown is still logged and
recorded in `lastFailure`.
Published floors/frontiers and pending detaches survive and recover on restart.

Only the worker returns its loans. It ends cancellation admission before restoring
settings or closing a connection. If cancellation has already started, the worker
waits for statement cancellation and connection abort to finish, skips restoration
and discards the session. A rejected abort leaves disposal to the worker. This
prevents a late cancellation from reaching the next borrower, including when a
claim transaction has just committed. The wait preserves interrupts and can
lengthen shutdown if the driver is slow. Claim release runs on a separate loan
that shutdown does not cancel.

A failed abort does not stop cancellation of the remaining loans. The owner
retries abort before release. If that also fails, it tries to close a distinct
underlying connection through JDBC `unwrap(Connection.class)`. It always attempts
to release the pool handle. See the [connection pool requirements](../publishing.md#connection-pool-requirements)
for close retries and the risk of passing changed settings to the next borrower.

## Failures and operations

Per-topic failures use PostgreSQL-time retry delays of 5, 10, 20, 40, then 60 seconds.
Discovery/connection failures use the same capped backoff locally. Failures are logged
through SLF4J (the application supplies its binding), retained as `lastFailure`, and recorded per topic in
`maintenance_topics.failures/last_error`. Successful passes clear the durable failure
count/message; `lastFailure` remains the latest observed exception, not a terminal
state. `completedTasks` counts completed passes, not records or guaranteed physical
changes. Inspect `isRunning` and logs as well as the durable state.

No superuser, extensions, privileged monitoring, tuning, or external service is needed.
Ordinary ownership of jpgmq objects is required. Raw long-running database transactions
can still delay partition DDL; timeouts/backoff keep the worker from waiting forever
in one attempt. Continuous backlog, very large partition counts, and slow storage can
outpace this modest budget. Unlimited plain retention grows storage/catalogs intentionally.
All processes sharing the schema must run the same library version. See [deletion-history validity](storage.md#deletion-history) and
[performance evidence](../../benchmarks/README.md).

Relevant PostgreSQL contracts: [row locks](https://www.postgresql.org/docs/18/explicit-locking.html),
[timeouts](https://www.postgresql.org/docs/18/runtime-config-client.html), and
[concurrent detach/FINALIZE](https://www.postgresql.org/docs/18/sql-altertable.html).


## Metadata lifecycle

An internal `WindowMetadata.prune(connection, topic)` operation runs through the same
claimed, fenced maintenance transaction. It selects one **reclaimed** window with
`FOR UPDATE SKIP LOCKED`, deletes at most 1,000 sealing-end rows, and deletes the window
row only when no ends remain. It can commit partial cleanup and resume after rollback,
backend loss or a lost commit response. Existing primary keys bound ordered selection;
no cascade, new index, table or separate claim protocol is needed.

Pruning retains:

- Active/prepared/sealed/reclaiming rows and their ends for operation and DDL recovery.
- The active window's immediate predecessor and its ends, used to distinguish an idle
  active window from one containing new records.
- Any window referenced by the current compaction header or candidates, including the
  latest published job used to classify ambiguous publication outcomes.

The monotonic `topics.active_window` and `compaction_state.job_id` identities are
never reset or pruned. They already make old rotation retries no-ops and old publication
tokens return false **before** source access. A stale preparer must revalidate its job
before storing candidates; a completed reclaimed source cannot become new job input.
An old reclaimer rechecks its explicit selected identity before DDL, so it cannot
mistake the next pending window for a completed target whose row has been pruned.
There is no additional pruning watermark and no loss of current recovery authority.

Replay floors, deletion-history boundaries, durable group progress and bootstrap
qualification live separately and are untouched. Readers do not need historical
window rows. Last-job staging is bounded per topic; application-created topics/groups
remain durable objects. Under continuing maintenance, obsolete history is drained,
leaving at most the predecessor and one older referenced job window in addition to
actual work. This is not an audit-history retention contract or a bound on legitimate
sealed backlog, physical base bloat, or the number of application-created entities.

`jpgmq.maintenance.work` with operation `prune` counts **metadata rows removed**;
operation `reclaim` counts physical windows completed. A SQL count of retained
`reclaimed` rows is a lifecycle gauge, not cumulative reclamation progress.
See [performance evidence](../../benchmarks/README.md).

Apply schema migrations with all jpgmq workers stopped. Startup DDL can require
exclusive locks; do not run mixed library versions against the same schema.
Ordinary object ownership suffices.
PostgreSQL documents [DDL locks](https://www.postgresql.org/docs/18/sql-altertable.html)
and [row locking](https://www.postgresql.org/docs/18/explicit-locking.html); Flyway's
[transaction protocol](https://documentation.red-gate.com/fd/migration-transaction-handling-273973399.html)
applies to startup migrations.
