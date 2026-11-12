# jpgmq

An embedded Kotlin/JVM messaging library for PostgreSQL 18+, requiring JDK 25.
Applications supply a JDBC `DataSource`; PostgreSQL provides storage and coordination.

Implemented: Flyway initialization, topic metadata, transactional offsets, windowed
record storage, synchronous and bounded asynchronous publishing, internal bounded reads/polling,
consumer-group coordination, durable group progress, a synchronous public consumer
with automatic membership maintenance, internal storage-window rotation, and
window-based retention/replay floors for non-compacted topics, explicit group
offset reset, and internal bounded compaction with ordered base/log replay and
compacted-window reclamation, explicit compacted consumer bootstrap, and bounded
tombstone expiration with deletion-history validity enforcement, and embedded storage maintenance.
OpenTelemetry API instrumentation records batch operations and propagates trace context
without installing an SDK or exporter; see [observability and API contracts](docs/observability.md).

[Compaction behavior](docs/compaction.md) covers bounded jobs, atomic publication,
and keyed-state replay. Fully folded source windows can be reclaimed; finite-retention
base tombstones can expire through [maintenance](docs/tombstone-expiration.md).
The [embedded lifecycle](docs/maintenance.md) schedules these operations inside applications.
The [design and experiments](docs/compacted-storage.md) describe the remaining work.

## Application lifecycle

```kotlin
Jpgmq.start(dataSource).use { maintenance ->
    // Storage is initialized; maintenance runs for producer-only or consumer-only apps.
    runApplication(dataSource)
    // Observe maintenance.isRunning / lastFailure; close before closing dataSource.
}
```

An optional caller coroutine scope can be supplied to `start`. One coroutine per
handle coordinates bounded work through PostgreSQL topic leases; multiple instances
may participate. Nonempty windows rotate at one hour or 64 MiB; empty topics do not
create windows repeatedly. Idle cycles wait five seconds, progressing cycles 100 ms.
See [scheduling, errors, resource limits, and recovery](docs/maintenance.md).

## Initialize and publish

The migration-only `initialize` below is useful for tools/tests. Applications normally
use the closeable `start` lifecycle above to enable automatic storage maintenance.

```kotlin
import jpgmq.*
import java.time.Duration

Jpgmq.initialize(dataSource)
val topic = dataSource.connection.use { connection ->
    connection.autoCommit = false
    try {
        Jpgmq.createTopic(connection, TopicConfig(
            "events", partitionCount = 4, retention = Duration.ofDays(7),
        )).also { connection.commit() }
    } catch (failure: Throwable) {
        connection.rollback()
        throw failure
    }
}
val publisher = Publisher(dataSource, topic)
val result = publisher.publish(PublishRecord(
    value = "created".toByteArray(),
    key = "account-42".toByteArray(),
    headers = listOf(Header("kind", "event".toByteArray())),
))
val results = publisher.publish(listOf(
    PublishRecord("updated".toByteArray(), key = "account-42".toByteArray()),
    PublishRecord(null, key = "account-42".toByteArray()), // tombstone
))
```

`Publisher` is synchronous and can be shared between threads with a thread-safe
`DataSource`. Each call borrows one connection, owns one transaction, and closes
that connection. The source must provide clean, independent connections. It never
closes the caller's source. Input lists and byte arrays must not be mutated during
the call; they are not retained after it returns. Buffers can be reused afterwards.
`Header` and `PublishRecord` compare binary contents, including header order. Their
buffers/lists are borrowed and mutable, and data-class `copy()` is shallow; these
objects are not deeply immutable. Keep contents stable when using them as hash keys.
Results preserve input order and identify the topic ID, logical partition, and
offset. Empty batches borrow no connection.

Names are case-sensitive: 1–249 ASCII letters, digits, `.`, `_`, or `-`, excluding
`.` and `..`. Partition counts are fixed and positive. Matching topic creation
returns the same identity/configuration, including under concurrency; conflicts
throw `IllegalArgumentException`. `compacted` defaults to `false`. Retention is a
positive whole-millisecond `java.time.Duration` fitting a `Long`, or `null` for
unlimited. Internal maintenance applies retention to complete sealed windows of
non-compacted topics, and folds compacted-topic history before reclaiming covered
source windows. Latest non-null values remain in the compacted base; eligible tombstones
expire only with deletion-history validity enforcement.
Compacted topics require non-null keys; empty keys and keyed tombstones remain valid.

Keys use **MurmurHash3_x86_32, seed 0**, with little-endian blocks. The partition is
`Integer.remainderUnsigned(hash, partitionCount)`; no sign-bit masking or absolute
value is used. Fixed vectors from the original SMHasher implementation test both
tails and high bytes. Null keys use a per-publisher round robin with a random
initial partition. An explicit `PublishRecord.partition` overrides either choice.

## Asynchronous publishing

Inside a coroutine:

```kotlin
AsyncPublisher(dataSource, topic).use { publisher ->
    val pending = records.map { publisher.submit(it) } // suspends when the buffer is full
    publisher.flush()
    val results = pending.map { it.await() }
}
```

One worker forms atomic batches by record count, binary bytes, or oldest-record age
(defaults: 512 records, 1 MiB, 10 ms). Accepted and in-flight records share a bounded
buffer (4,096 records / 8 MiB); at most one publishing connection is borrowed.
Sequential submissions retain per-partition order. Input arrays and header lists are
borrowed from the start of `submit` until rejection or receipt completion; keep them
stable, including while waiting for capacity. Cancelling `await` does not cancel a
record. Receipts preserve `PublicationException.outcome`; failed producers stop without
retrying, including ambiguous commits. `flush` waits for the accepted prefix;
`shutdown`/`close` drain, while `abort` requests cancellation and resolves accepted work.
Optional caller scopes parent the lifecycle. See [ownership, failures, and shutdown](docs/async-publishing.md)
and the [bounded PostgreSQL comparison](benchmarks/async-publishing.md).

## Consume and commit

```kotlin
val group = GroupConfig("billing", InitialOffset.EARLIEST)
Consumer(dataSource, topic, group).use { consumer ->
    while (running) {
        val batch = consumer.poll() // defaults: 256 records, 1 MiB, up to 100 ms idle wait
        process(batch.records)
        consumer.commit(batch)
    }
}
```

Initialize the schema before construction. Construction creates/matches the durable
one-topic group and joins with a fresh `memberId`. Every consumer using that group
must supply matching configuration. `InitialOffset.LATEST` is the default; missing
partition positions initialize on their first successful poll. `EARLIEST` replays
from the current replay floor (initially zero). Reassignment resumes existing
durable positions without recalculating them.

A consumer permits **one outstanding delivery or bootstrap-completion batch**. Commit it before polling
again; retry processing that same batch, or close/recreate the consumer to replay
uncommitted work. There is no arbitrary-offset or partial-batch acknowledgement API.
`batch.nextOffsets` contains exclusive boundaries only for partitions represented
by its records or explicit bootstrap-completion proofs. Repeated commits are idempotent while their generations remain valid,
even after later batches commit. Ordinary empty batches acknowledge nothing; first polling
may initialize unset positions, but ordinary empty polls do not advance initialized positions.
The record collection and boundary map are unmodifiable. Binary buffers and header
contents belong to the delivery and remain mutable; changing them cannot alter its
private commit boundaries. `ConsumerRecord` uses object identity, not binary value equality.

Every read sweep discovers assignments under the existing shared group fence and
performs all partition reads on that same short transaction. Reassignment waits for
read completion. A batch can become stale immediately afterwards, including during
application processing. A stale commit throws `OwnershipLostException`, atomically
rejects the entire batch, and discards local cursors so subsequent polls replay from
durable positions. If membership itself expired, the instance must be recreated.
No connection, transaction, or ownership lock remains held during processing or idle
poll waits. Use one caller for `poll`/`commit`; `close` is safe from another thread.

One managed coroutine renews membership and reconciles assignments every lease/3
(default 10 seconds). It uses shared `Dispatchers.IO` workers and separate short
transactions, with no thread or connection per partition. The default scope belongs
to the consumer; optionally pass `scope = applicationScope` to parent its lifecycle.
Parent cancellation stops the consumer and attempts graceful leave. Closing cancels
only its own jobs, aborts active owned connections, waits for cleanup, and never
closes the DataSource or cancels the caller's scope. Supply clean independent writable
`READ COMMITTED` connections with bounded acquisition/network timeouts; allow capacity
for foreground work and maintenance concurrently (at most two connections per consumer).
Statements are capped at five seconds, preserving a stricter caller timeout.

Unexpected database/maintenance failures stop the instance. The cause is available
as `consumer.failure`; subsequent operations and close surface `ConsumerFailedException`.
Close the failed instance and construct a new one after recovery. There is no silent
membership revival or automatic application retry. If leave cannot reach PostgreSQL,
lease expiry and another member's reconciliation recover its partitions.

`ConsumerCommitException.outcome` distinguishes `NOT_COMMITTED`, `UNKNOWN` (commit
response lost), and `COMMITTED` (acknowledged commit followed by cleanup failure).
Unknown outcomes require inspecting/recovering durable state, not assuming rollback.
Processing exceptions never commit automatically. Delivery is **at least once** from
the initialized or explicitly reset position; crashes, rebalances, and failed commits can cause replay.
These guarantees do not provide exactly-once processing or protect external side effects.
See [consumer cost observations](benchmarks/consumer-baseline.md).

## Bootstrap compacted state

Use `Consumer.bootstrap(dataSource, topic, group)` to explicitly rebuild from empty
keyed application state. All group partitions must be inactive first. Bootstrap starts
at zero and captures fixed committed ends, preserving old base values even when an
ordinary continuation cursor would skip them. Compaction is capped at unfinished
boundaries while publishing continues normally.

Use the same poll/process/commit loop, **including empty batches carrying
`batch.bootstrapCompletions`**. `consumer.bootstrapProgress()` reports durable targets
and completion flags for the group; require one entry for every topic partition and
all flags complete for initial readiness. The same consumer then continues beyond
its captured boundaries. Ordinary empty polls still commit nothing.

After interruption, `Consumer.resumeBootstrap(...)` explicitly confirms that the
previous materialized state is available for assigned partitions. If state was lost,
stop members, clear/rebuild it, and start a new bootstrap. Ordinary construction rejects
unfinished bootstrap intent. A valid cursor/completion flag does not restore local
state. Unfinished partitions have **one hour of validity**. For longer rebuilds, call
`consumer.renewBootstrap()` well before expiry, including during long application
processing; it extends currently owned unfinished partitions by one hour without
committing progress. Heartbeats do not renew bootstrap validity. Inspect
`validUntil`/`expired` in bootstrap status. `BootstrapExpiredException` requires stopping
members, clearing/rebuilding application state, and starting a fresh bootstrap;
expired progress cannot be resumed or renewed. Compaction releases expired protections
transactionally, so abandoned bootstraps cannot indefinitely retain source history.
See [lifecycle, locking, recovery, and limitations](docs/bootstrap.md).

After compacted deletion history expires, continuation below its per-partition boundary
fails with `DeletionHistoryGapException`, including empty polls and stale commits.
Stop consumers and clear/rebuild external state before a fresh `Consumer.bootstrap(...)`;
it includes live base records older than that boundary. An EARLIEST reset alone grants
no rebuild authority. LATEST reset deliberately skips history and does not repair state.
Valid unfinished bootstraps defer expiration; expired protection is released transactionally.

## Reset group progress

`Jpgmq.resetOffsets(connection, group, partitions, target)` explicitly resets selected
partitions of an **existing group**, addressed by its globally unique name. The
nonempty partition set and `InitialOffset.EARLIEST`/`LATEST` target are required.
Earliest selects each current replay floor; latest selects each committed partition
end. It permits forward/backward movement and can initialize unset positions, without
changing the group's initialization policy or unselected progress/assignments.
The returned map contains exclusive next offsets, **staged until the caller commits**.
A reset aborts bootstrap on selected partitions, clears their completion metadata,
and releases their compaction caps. It does not count as successful bootstrap.

Selected partitions must have no live owner. Stop consumers that could own them;
leaving one consumer may immediately assign its partitions to another group member.
Expired assignments can be reset without joining a new consumer or reconciling the
whole group: reset clears only selected expired owners and increments their fencing
generations. Already unowned assignments keep their generations. It does not delete
member rows or change unrelated assignments. A live owner rejects the entire request
with `IllegalStateException`; invalid groups/partitions/empty requests raise
`IllegalArgumentException`.

For retention-gap recovery, observe the failure, stop the failed instance and other
group members that could take the selected partition, explicitly reset, then create
a new consumer using the same topic/group configuration. Public consumer failures
provide `topicId`, `group`, `partition`, `committedOffset`, `nextOffset`, and
`replayFloor`; `committedOffset` is the durable starting position, not the delivered
batch's end. Standalone internal reads have no group context, so `group` and
`committedOffset` are null. `use` keeps the original failure primary if close also
reports `ConsumerFailedException`; manual close can report that known terminal failure
after cleanup. The failed consumer instance cannot be reused.

After catching `gap` and stopping the consumers:

```kotlin
val positions = dataSource.connection.use { connection ->
    connection.autoCommit = false
    try {
        val reset = Jpgmq.resetOffsets(
            connection, group.name, setOf(gap.partition), InitialOffset.EARLIEST,
        )
        connection.commit()
        reset
    } catch (failure: Throwable) {
        connection.rollback()
        throw failure
    }
}
// Create a new Consumer(dataSource, topic, group) and resume the poll/process/commit loop.
```

Use one group per short `READ COMMITTED` transaction. Reset takes the existing
exclusive group fence, locks selected members in UUID order, then progress/floors in
partition order. Lease classification uses fresh database time after member-lock waits.
A new statement samples all targets after floor locks are acquired; pending producer
allocations are excluded without locking publishers. One bulk update stages progress
and any expired-owner fences. Group joins, rebalances, polls and commits serialize
against the group fence; unrelated groups and unselected members' heartbeats proceed.
An earlier validated commit must finish before reset; an outdated owner cannot commit
afterward. Existing transaction-timeout rules apply, and caller timeouts are preserved.

Reset never commits, rolls back, closes, or retains the caller's connection. Roll back
after errors; savepoint rollback also undoes staged progress/fences. A lost commit
response can be ambiguous: inspect durable state before deciding to retry, especially
because another latest reset may select a later end. No automatic reset/retry occurs.
Retention can invalidate a reset position again after its transaction finishes.
Backward reset deliberately replays records; forward reset deliberately skips them.
Neither choice restores or discards external application state automatically.

## Transactions and visibility

Publishing validates and encodes inputs before borrowing a connection. It locks
the active-window pointer with `FOR SHARE`, then all touched counter rows with
`FOR NO KEY UPDATE` in `(topic_id, partition_id)` order. It reserves ranges and
inserts records in the **same transaction**, committing the entire batch together.
Inserts group rows by logical partition and use multi-row statements of at most
1,024 records, including across logical partitions. Larger batches remain atomic.

Counter locks remain held through commit. A later producer on the same partition
cannot reserve or commit a higher offset while an earlier reservation is pending.
Readers see committed records only. Rollback removes inserted rows and counter
changes; independent logical partitions can progress concurrently. Database append
timestamps use `statement_timestamp()`, not client time or commit time.

There are no automatic retries. Input errors throw `IllegalArgumentException`
(or `ArithmeticException` for exhausted offsets). SQL failures throw
`PublicationException`, preserving the cause and reporting `outcome`:

- `NOT_COMMITTED`: commit was not attempted or PostgreSQL definitively rejected it.
- `UNKNOWN`: commit may have succeeded; SQLSTATE is `08007`. Blind retry can duplicate records.
- `COMMITTED`: commit succeeded but connection cleanup failed; `records` contains the committed results.

PostgreSQL's default `READ COMMITTED` works directly. Stronger isolation can produce
serialization failures; the application decides whether to retry a known rollback.
There is no producer idempotency or duplicate-suppression protocol yet.

Offset reservation and its partition-address type are internal implementation
machinery; application appends go through `Publisher`. Committed allocations and
records therefore belong to the same transaction. Offsets start at zero; the last
allocatable offset is `Long.MAX_VALUE - 1`. Failed or rolled-back publications do
not introduce gaps.

Existing gaps from committed bare reservations made through the old Milestone 2 API
are preserved during upgrade; records are not fabricated to fill them. Retention and
compaction deliberately remove replay records without reusing their offsets.
Direct SQL or reflective access can bypass the library protocol and is unsupported;
internal visibility is an API boundary, not a database security boundary.

## Internal reading foundation

`PartitionReader` and `PartitionPoller` are internal building blocks used by the
public consumer and integration tools. Reads select one logical partition from an **inclusive**
start offset, in increasing offset order. The exclusive next cursor is the last
returned offset plus one; an empty result preserves the input cursor. Gaps are
crossed by reading the next stored offset, never by adding the record count or
consulting a separately queried high-water counter. `Long.MAX_VALUE` is a valid
end cursor, but not an allocatable record offset.

Limits default to 256 records and 1 MiB. Counts must be 1–10,000 and byte budgets
1–64 MiB. Bytes count raw key + nullable value + encoded header frame, excluding
fixed metadata, JDBC/wire framing, and JVM object overhead. A read always returns
the first available record even if it alone exceeds the byte budget, then stops.
It never skips an oversized record to return a later smaller one. Returned buffers
are owned by that result and can be mutated without affecting stored data or later
reads; they are not deeply immutable.

One SQL statement sizes a count-bounded candidate prefix, then fetches only the
payloads in the byte-bounded prefix. Both phases share the statement snapshot.
The existing primary-key indexes provide ordered scans across physical windows;
no additional log index is needed. Under PostgreSQL statement snapshots
and the publisher's commit-order locks, advancing past returned records cannot
skip a pending lower publication. The source must supply clean auto-commit
connections for standalone reads, which set `READ COMMITTED` and own a short
transaction. A preceding query validates and share-locks the replay floor through
read completion. Polls validate all selected cursors together in partition order,
including partitions omitted by the result budget. The public consumer uses the
same protocol inside its fenced read transaction; no transaction spans application
processing or idle waits.

A poller owns an in-memory cursor per selected partition and applies global record
and byte limits. It rotates its first partition each call to prevent starvation;
order across partitions is unspecified, and each partition read has its own
statement snapshot. A poll is not an atomic cross-partition snapshot. An oversized
record is returned alone when the poll is otherwise empty, or deferred in SQL
without fetching its payload or advancing its cursor. Cursor
updates become effective only after the complete poll succeeds. Failed polls can
therefore be retried from the same positions.

Empty polls optionally retry at intervals up to 100 ms, with a bounded idle-wait
budget. Query/connection time is additional to that budget. There is no retained
connection during waits, long-lived transaction, background task, or notification
infrastructure. Polling is single-threaded; another thread may close the poller to
wake a wait and cancel an active JDBC statement. Thread interruption also stops
polling. Reads have a five-second query timeout as a backstop (including the small
race between registering a statement and starting execution); connection acquisition
must be bounded by the supplied pool/driver. Closing never closes the DataSource.

## Internal consumer-group coordination

`ConsumerGroups` provides `create`, `join`, `heartbeat`, `reconcile`, `leave`,
`assignments`, and `lockOwnership`, using caller-owned JDBC connections. Group names
follow topic naming rules and are globally unique: a name identifies one fixed
topic, initial-offset policy (`LATEST` by default, or `EARLIEST`), and lease duration
(default 30 seconds; 1 ms–1 day in whole milliseconds). Repeated matching creation
returns the same identity; conflicting topic/configuration is rejected. Progress
initialization uses this stored policy independently for each group-partition.

Every join registers a fresh database-generated UUID member and rebalances in the
same transaction. Heartbeats renew the database-time lease and return its deadline,
or `null` for expired/departed/unknown members. Expiry is exclusive: `lease_until >
clock_timestamp()` is required. A heartbeat locks the member **before** checking
time, so waiting cannot revive an expired lease. Closing a connection does not
leave the group. `leave` removes membership and promptly rebalances; `reconcile`
removes expired members and restores balance. Recovery is caller-driven: join and
leave reconcile automatically; future consumers must also reconcile periodically.
There is no heartbeat thread, scheduler, or permanent coordinator connection.

Rebalances lock one group row with `FOR NO KEY UPDATE`, then its members in UUID
order, before sampling server time. The deterministic assignment keeps as many
existing owners as possible, gives each active member `floor(P/M)` or `ceil(P/M)`
partitions, and retains lower partition IDs on overloaded members. Remainder slots
favor existing owners; remaining ties use UUID order. Only necessary transfers are
updated, in one bulk statement. Each owner change (including becoming unowned)
increments that partition's generation; unchanged owners keep their generation.
No active members means no owned partitions. Generation overflow aborts the transfer.

`assignments` is a snapshot for inspection, never an authority check. Progress writes
call `lockOwnership(connection, member, partitionGenerations)` and act only on `true`,
using that **same transaction**. It takes a shared group
lock, then validates every requested member/partition/generation and a live lease.
Reassignment waits until the transaction ends; already validated work may commit
after lease expiry, before replacement becomes authoritative. Concurrent validations
can share the lock, and unrelated groups remain independent. Fencing cannot stop
application code already running; it protects database authority and future commits.

Creation, membership changes, and ownership validation enforce `READ COMMITTED`;
heartbeat and inspection are single statements and also permit stronger isolation
(which can fail with serialization errors). Use one group per short transaction;
keep heartbeat, membership-change, and validated-progress transactions separate.
Commit or roll back promptly, and never hold these locks during application processing.
The library closes only its statements/results/arrays, never the caller's connection
or DataSource, and performs no automatic retries.

To prevent a paused session pinning locks indefinitely, operations taking authority
or member locks enable a transaction-local PostgreSQL `transaction_timeout` equal
to the group lease when it is disabled. That timer starts when enabled; it does not
retroactively cap the age of an already open transaction. Repeated operations do
not renew that timer.
An existing nonzero caller timeout is honored unchanged, including a longer one;
it can therefore delay handoff beyond lease expiry. Timeout terminates the session
and rolls back its transaction, releasing locks. Local settings disappear at commit
or rollback. Group operations support ordinary local JDBC transactions, not prepared
(two-phase) transactions, which PostgreSQL exempts from this timeout. Bound
acquisition/wait times appropriately and start fresh transactions.
Coordination cost measurements are in [coordination-baseline.md](benchmarks/coordination-baseline.md).

## Internal durable progress

`GroupProgress.initialize(connection, member, partitionGenerations)` returns the
exclusive next offsets to resume from, initializing missing positions exactly once.
`read(connection, group, partitions)` inspects initialized positions; absent entries
mean uninitialized, and inspection grants no authority. Progress lives in the durable
assignment row's nullable `next_offset`, using existing identities/constraints and
indexes. Assignment changes preserve it; no extra timestamps or generation copies
are written. Repeated initialization returns existing progress without updating it.

`EARLIEST` uses the current replay floor, including sparse histories.
`LATEST` samples the transactional partition counter's **committed** end at the
initialization UPDATE statement's snapshot, after acquiring progress locks. This is
first successful initialization, not group creation, assignment time, or transaction
commit time. All newly initialized partitions in a request share that snapshot.
An initialization rolled back is not successful and may be sampled again. Pending
publications are excluded without blocking producers; publications committed after
that snapshot remain readable from the saved cursor. No record count, physical
window boundary, or separate record scan determines the latest position. Replay
floors are locked before sampling ends; initialization cannot race their publication.
Compacted EARLIEST currently starts at zero because its replay floor stays zero.
Reclamation preserves base records older than the durable cursor; that cursor does
not reconstruct lost application state. See [compacted replay](docs/compaction.md).

`commit(connection, member, offsets)` accepts `Map<Int, OffsetCommit>`, carrying a
generation and exclusive next offset per partition. It validates ownership through
the existing shared group lock, then locks requested
assignment/progress rows in partition order. A fresh statement after those lock waits
samples committed ends. Every partition must be initialized and every requested
cursor must be between its durable position and that committed end, inclusive.
The durable starting position must also be at or beyond the locked replay floor;
a stale batch cannot bridge expired history even if its requested end is valid.
Positions may lie in gaps. All validation precedes one bulk update, so an invalid
batch changes no progress. Only changed positions are updated; independent partitions
and groups can progress concurrently. Successful validation pins authority through
the transaction, including lease expiry, as described above.

The return value is the number of advanced partitions; zero means an authorized,
unchanged request. Both initialization and commit results are **staged**, becoming
durable only when the caller commits the same short `READ COMMITTED` transaction.
`StaleOwnershipException` rejects revoked/expired membership or wrong generations;
invalid cursor requests throw `IllegalArgumentException`, and uninitialized progress
throws `IllegalStateException`. SQL failures propagate as `SQLException`. Roll back
after failures; rollback/savepoint rollback also undoes staged initialization/progress.
These methods do not call commit, rollback, or close on the caller's connection
and do not retain it.
A transport failure during the caller's JDBC commit may leave its outcome unknown;
there is no automatic retry or claim that such a failure proves rollback. Durable
positions can be inspected afterwards. These checks do not prove application work
was performed, provide exactly-once processing, or protect external side effects.

See [progress cost measurements](benchmarks/progress-baseline.md) for batch SQL
counts and a PostgreSQL execution plan.

## Internal retention and replay validity

`Retention.reclaim(dataSource, topic)` attempts **at most one** oldest outstanding
window and returns whether it completed cleanup. `false` includes no eligible work
or another maintainer holding that window; it does not mean all maintenance is done.
The embedded lifecycle schedules this operation. Unlimited retention is skipped. Compacted windows additionally
require every published compaction frontier to cover its sealed partition end and no
unfinished source job. They are reclaimed without changing replay floors or group
progress; latest values and tombstones remain in the base. See [the protocol](docs/compaction.md).
Connections must be clean, independent, and default to `READ COMMITTED`; at most two
are borrowed during cleanup. The caller's `DataSource` is never closed.

Eligibility uses database `clock_timestamp()` and elapsed milliseconds since sealing.
The complete retention period must have elapsed **after the seal**, conservatively
ensuring every append has its minimum lifetime. Retention may therefore exceed the
configured duration substantially in long-lived windows. Active, prepared, and
non-expired windows are preserved; window IDs are processed in order. Lagging durable
group positions do not prevent reclamation. Brief in-flight read/commit transactions
can delay floor publication, so end transactions promptly.

`replay_floors` stores one durable exclusive-next-offset floor per topic-partition,
separately from producer heads, physical window boundaries, and group progress.
Floors start at zero. For **non-compacted** topics, a transaction locks the oldest candidate and every floor in
partition order, advances floors to that window's sealed ends, and changes `sealed`
to `reclaiming`. Empty partitions/windows need no floor update. All changes commit
before any physical detach; rollback leaves both replay validity and storage intact.
`Retention.publishFloor(connection, topic)` is the internal caller-transaction phase;
its result is staged until commit. Never detach based on an uncommitted result.

Cleanup locks that window's metadata row, inspects `pg_inherits`, and uses
`DETACH PARTITION CONCURRENTLY` on a separate auto-commit connection. It holds
`SHARE UPDATE EXCLUSIVE` on the parent rather than `ACCESS EXCLUSIVE`, and waits
for old users of the parent; ordinary new appends and valid reads continue.
Interrupted detach leaves `inhdetachpending`; retry uses `FINALIZE` on the metadata
lock's own connection. PostgreSQL FINALIZE waits for older snapshots, which can
include unrelated transactions; a separate guard transaction would self-block it.
Drop and `reclaimed` metadata then commit together. Failure leaves an attached pending
partition, a detached table, or a missing table, all recognized on retry. Completed
window identities and sealed boundaries remain for recovery; physical tables/indexes
are removed without row deletion or vacuuming the log. No automatic SQL/commit retry
is performed, and a transport error can have an ambiguous outcome; reinvoking this
idempotent maintenance operation inspects durable state. Use acquisition, statement,
and network timeouts appropriate to the environment. See
[PostgreSQL's detach contract](https://www.postgresql.org/docs/18/sql-altertable.html).

Readers and fenced progress operations share-lock floors through their transaction.
Consumers therefore cannot validate an old floor and then silently read/commit after
its invalidation. `EARLIEST` initializes at the locked floor; `LATEST` still samples
the committed end on first initialization. Retention never resets existing progress.
A cursor below its floor raises public `RetentionGapException`, even on an empty poll.
An outstanding batch can expire during processing; committing it then fails atomically.
The consumer stops on that failure; use the explicit reset/restart sequence above.
Consumers at or above every relevant floor continue normally. Physical cleanup may lag published invalidation; surviving
expired rows do not make an invalid position replayable again.

## Physical storage and initialization

Every topic has a logged parent table `jpgmq.topic_<id>`, partitioned by **storage
window ID**, and initially one child `jpgmq.topic_<id>_w0` for window `[0, 1)`.
Logical partition IDs are row values; they are not PostgreSQL physical partitions.
An insert trigger provisions the log and initial window in the topic transaction.
V3 also provisions existing V2 topics without resetting their counters.

`jpgmq.storage_windows` registers windows; `topics.active_window` references a valid
window through a deferred foreign key. Window management remains internal;
the embedded lifecycle schedules rotation and subsequent bounded maintenance.

`StorageWindows.provision(connection, topic, window)` prepares and attaches the
next empty physical partition. Commit that transaction before calling
`StorageWindows.activate(connection, topic, window)` in another short transaction.
Both require caller-owned `READ COMMITTED` transactions and never commit or close
the connection. Explicit consecutive target IDs make repeated/concurrent attempts
idempotent: `true` means this transaction changed state; already prepared/activated
targets return `false`, including older targets after subsequent rotations. Targets
must be between 1 and `Long.MAX_VALUE - 1`; skipping windows is rejected.

Provisioning inserts metadata, creates a standalone table with matching constraints
and indexes, then attaches it, atomically. A validated range check avoids an attach
validation scan. PostgreSQL takes `SHARE UPDATE EXCLUSIVE` on the parent and
`ACCESS EXCLUSIVE` on the new child; existing publishers/readers can proceed.
`CREATE TABLE ... PARTITION OF` would instead take an exclusive parent lock.
There is no default partition. Provisioning failure rolls back metadata and DDL
together; an attached, prepared window survives an interrupted activation for retry.
See [PostgreSQL's attach contract](https://www.postgresql.org/docs/18/sql-altertable.html).

Activation takes `FOR NO KEY UPDATE` on the topic row, conflicting with publishers'
existing `FOR SHARE` gate. After all earlier publishers finish, a separate statement
captures every committed partition head. It seals the old window, activates the next,
and changes the pointer in the same transaction. The transition becomes effective at
commit; later publishers select the new window. Multi-partition batches cannot straddle
a rotation. Activation performs no DDL and does not block ordinary readers or unrelated
topics. Lock acquisition can wait on publishers; caller timeouts and prompt transaction
completion bound operational waits. PostgreSQL row-lock admission is not a FIFO contract.
As with offset allocation, sealing relies on the library write protocol, not protection
against direct SQL by the schema owner. No per-record lifecycle trigger is added.

Windows have `prepared`, `active`, or `sealed` state, creation (`opened_at`), activation,
and seal timestamps; a partial unique index permits at most one active window per topic.
`window_partition_ends` stores each partition's **exclusive committed end at sealing**,
including empty partitions. The preceding window's ends give the next window's start
boundaries; window zero starts at zero. Empty consecutive windows may share boundaries.
These physical boundaries identify sealed maintenance candidates, **not replay floors**
or permission to delete data. Rotation alone advances neither replay floors nor group
progress. Retention separately publishes invalidation before detaching a window.
Readers scan the parent across surviving windows, independently of the active pointer.

The primary key `(partition_id, record_offset, window_id)` supports ordered offset
reads without a second log index. PostgreSQL requires partitioned unique keys to
include the physical partition key: cross-window offset uniqueness therefore relies
on the transactional allocation protocol. Write through the library and reserve the
managed schema for it. The log needs no key index; compacted topics have a separate keyed base and offset/hash indexes.

Keys/values are `bytea`; null values are tombstones. Headers are an ordered, versioned
`bytea` frame: one version byte (`1`), a big-endian int32 count, then for each header
an int32 UTF-8 name length/name followed by an int32 value length/value. Names may
repeat and include NUL; values are non-null arbitrary bytes, including empty arrays.
Lengths count bytes. The schema checks the frame version/minimum length; the library
constructs the frame before starting a transaction.

Run blocking `Jpgmq.initialize(dataSource)` at startup, outside application
transactions. It checks PostgreSQL 18+ before schema changes. Flyway coordinates
concurrent startup, validates history, and never automatically baselines or repairs.
Schema/history bootstrap can remain after migration failure; transactional SQL
migration effects roll back. Fix the cause and retry. Migrations live under
`jpgmq/db/migration`, separately from application migrations.

Initialization needs capacity for two borrowed connections and `CREATE` on the
database, or an owned pre-created empty `jpgmq` schema. Topic creation also needs
permission to create tables in `jpgmq`. The test/application schema owner needs no
superuser privileges. Applications supply their connection pools and logging setup.

## Build and validate

Install JDK 25 and Docker with Compose. The checksum-verified wrapper pins Gradle
9.7.1; Kotlin 2.4.21 targets JVM 25 for library and test code. Runtime dependencies
are Flyway 13.12.1 (core/PostgreSQL module), pgJDBC 42.7.14, SLF4J API 2.0.20,
OpenTelemetry API 1.68.0 (including its context API), and Kotlin's standard
library. Tests use JUnit Jupiter 6.1.3. JDBC directly serves the publishing hot path;
there is no JDBI, bundled pool, or logging binding. Kotlin coroutines 1.11.0 serves
consumer, maintenance, and async publisher lifecycles, and is exposed transitively for scope integration.

```sh
./gradlew assemble                 # no database required
./gradlew test                     # metadata, hash, binary format tests
docker compose up -d --wait --wait-timeout 90
./gradlew clean build --warning-mode fail
# or: ./gradlew integrationTest
docker compose down --volumes     # also run after validation failure
```

The reserved Compose project `jpgmq-test` uses PostgreSQL 18.6 and 17.11 on Alpine
3.24; 17 tests minimum-version rejection. Test data is disposable tmpfs. Connections
use loopback ports 55432/55433 and `postgres` / `jpgmq-test`. Export
`JPGMQ_TEST_PORT` / `JPGMQ_TEST_OLD_PORT` before both Compose and Gradle to change ports.
Tests create/drop isolated databases and nonsuperuser owners, fail rather than skip
when PostgreSQL is unavailable, and always rerun when requested. Deterministic
barriers, PostgreSQL lock observation, and injected failures test concurrency and
visibility without timing sleeps. Reports: `build/reports/tests/integrationTest/`.
`.editorconfig` defines formatting; compiler warnings fail the build. Check whitespace
with `git diff --check`. Never change an applied migration's contents.

With Compose running, `./gradlew integrationTest --tests jpgmq.MixedWorkloadIntegrationTest`
checks concurrent messaging/maintenance and controlled resource failures.
`python3 scripts/validate-agent.py` launches isolated sampled/unsampled/disabled Java-agent
applications with console exporters; its agent is a validation-only cached dependency.
See [resilience observations](benchmarks/resilience.md) and the deferred
[pre-release cleanup assessment](docs/prerelease-cleanup.md).

## PostgreSQL baselines

See [benchmark instructions and results](benchmarks/README.md). The separate Gradle
`publishBenchmark` task uses real PostgreSQL, synchronous commits, fixed producer
connections, several batch sizes, and contended/independent partition workloads.
`asyncPublishBenchmark` compares individual calls, explicit batches, and async batching
using bounded inputs; see [methodology and measurements](benchmarks/async-publishing.md).
`telemetryBenchmark` compares absent, no-op, unsampled, and recording instrumentation
with bounded fixtures and in-memory test providers; see [overhead measurements](benchmarks/telemetry.md).
The `readBenchmark` task measures internal sequential polling, including a concurrent
publisher case. The benchmark Compose override uses a disk-backed volume rather
than tmpfs.
`windowBenchmark` measures provisioning/activation and publishing with one versus
multiple windows. See [window rotation measurements](benchmarks/window-baseline.md)
for its setup, lock observations, and limitations. `retentionBenchmark` measures
floor validation, publication, cleanup, and I/O before/after reclamation; see
[retention measurements](benchmarks/retention-baseline.md). `compactionBenchmark` measures
complete bounded preparation/publication, base/TOAST growth, ordered replay, and
concurrent appends; see [compaction measurements](benchmarks/compaction-baseline.md).
`compactedReclamationBenchmark` measures physical space removal, replay before/after,
and publishing during detach; see [reclamation measurements](benchmarks/compacted-reclamation-baseline.md).

Relevant upstream contracts: [PostgreSQL partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html),
[row locks](https://www.postgresql.org/docs/18/explicit-locking.html),
[transaction isolation](https://www.postgresql.org/docs/18/transaction-iso.html),
[ordered index scans](https://www.postgresql.org/docs/18/indexes-ordering.html),
[JDBC result buffering](https://jdbc.postgresql.org/documentation/query/),
[database timestamps](https://www.postgresql.org/docs/18/functions-datetime.html),
[transaction timeouts](https://www.postgresql.org/docs/18/runtime-config-client.html#GUC-TRANSACTION-TIMEOUT),
[original MurmurHash3](https://github.com/aappleby/smhasher/blob/master/src/MurmurHash3.cpp),
[Kotlin toolchains](https://kotlinlang.org/docs/gradle-configure-project.html),
[Flyway startup coordination](https://documentation.red-gate.com/flyway/reference/usage/frequently-asked-questions).
