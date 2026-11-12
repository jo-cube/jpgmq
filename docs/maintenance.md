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

The scope is optional. `start` first runs existing PostgreSQL validation and Flyway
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
jobs, reclaim one oldest window, and expire at most 1,000 tombstones in one partition.
Compaction yields between jobs after 250 ms or 32 MiB of source input, whichever
comes first; a single job may exceed these soft budgets. Each job retains its own
short transactions and renews the claim before starting. This amortizes scheduler
pacing without letting one topic consume an unbounded pass. Expired
bootstrap protections are invalidated through existing compaction/expiration entry
points, including on otherwise idle topics. No consumer-lag check gates reclamation.

Busy cycles that made progress wait 100 ms; idle cycles wait five seconds. A no-op
hint gets the idle delay, not an unbounded busy loop. Nonempty active windows rotate
after **one hour** or at least **64 MiB of total relation storage** (heap, indexes,
TOAST). Prepared successors are recovered even after interruption. Empty active
windows do not rotate; after sealing a low-volume window, its empty successor stays
idle until publishing resumes. Retention remains a minimum lifetime; rotation,
whole-window eligibility, and scheduling may delay expiration further.

A partition scan cursor advances across cycles, so young/empty partitions do not
prevent checking later partitions. Completed passes persist it; idle probes advance
the local scan without metadata writes. Restart reloads the persisted position and
may repeat probes. Topic pagination and the two-pass limit preserve fairness under
backlog. A needed topic skipped by the pass budget retains its partition probe until
it is selected; discovery alone must not skip that partition. Limits/cadences are fixed policy, not a new configuration framework or a
promise that any publish rate can be compacted by one instance.

No connection/transaction survives a scheduler wait or application processing.
One worker usually uses one connection; concurrent detach uses two, as before.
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
Before returning pooled connections, statement timeout, isolation, network timeout,
and clean auto-commit state are restored; failed restoration discards the connection.
The caller must still configure DataSource connection/pool-acquisition timeouts:
opaque blocking `getConnection()` cannot be bounded by JDBC settings applied afterward.

Close stops new work, sends statement cancellation before aborting borrowed connections,
joins the coroutine, and relinquishes claims by the instance's unique identity. This
also handles lost claim-commit replies. If the database is unavailable, leases expire;
paused transactions can delay takeover until the bounded transaction ends. Parent
scope cancellation performs the same cleanup, with blocked SQL subject to the timeouts.
Published floors/frontiers and pending detaches survive and recover on restart.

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
outpace this modest budget. Unlimited retention grows storage/catalogs intentionally.
Upgrade all consumer/maintenance processes together before enabling tombstone expiration;
the established no-mixed-version policy remains unchanged. See [deletion-history validity](tombstone-expiration.md) and
[measurements](../benchmarks/maintenance.md).

Relevant PostgreSQL contracts: [row locks](https://www.postgresql.org/docs/18/explicit-locking.html),
[timeouts](https://www.postgresql.org/docs/18/runtime-config-client.html), and
[concurrent detach/FINALIZE](https://www.postgresql.org/docs/18/sql-altertable.html).
