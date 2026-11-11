# Explicit compacted bootstrap

**Bootstrap starts from empty keyed application state. Continuation resumes existing
materialized state.** A durable cursor alone proves neither that local state exists
nor that an arbitrary cursor can reconstruct it. Bootstrap is available only for
compacted topics; finite-retention tombstones may expire under the protected
[deletion-history protocol](tombstone-expiration.md). Materialized keys are scoped
to (topic, logical partition, binary key), with no cross-partition key ordering.

## Lifecycle

```kotlin
// Stop all existing group members and clear/rebuild this group's external state first.
Consumer.bootstrap(dataSource, topic, group).use { consumer ->
    while (running) {
        val batch = consumer.poll()
        applyInPartitionOrder(batch.records)
        consumer.commit(batch) // Also acknowledge empty bootstrap-completion batches.

        val progress = consumer.bootstrapProgress()
        val initialCutComplete = progress.size == topic.config.partitionCount &&
            progress.values.all { it.complete }
        // Initial readiness can now be recorded by the application. The same consumer
        // continues receiving newer records; completion does not mean currently caught up.
    }
}
```

`Consumer.bootstrap(...)` creates or uses the matching group configuration, requires
**all group partitions to have no live owner**, resets their durable positions to zero,
captures their committed producer ends B in one statement snapshot, installs unfinished
bootstrap metadata, and joins with a new member identity, atomically. It does not clear
external state. It does not change the group's EARLIEST/LATEST initialization policy.
Those existing policies and the ordinary `Consumer(...)` continuation constructor retain
their meanings. Starting another bootstrap is an explicit whole-group rebuild; stop
other members and start with empty state again.

`Consumer.resumeBootstrap(...)` is an explicit assertion that materialized state for
the group's **durably acknowledged prefix** is available for any partition this member
may acquire. It joins with a new identity and reloads durable positions, targets, and
completion flags on assignment changes. It does not restore application state or make
an expired identity valid again. Use this factory for additional members of an active
bootstrap, with shared/transferred materialized state and coordinated application
writes. Ordinary construction rejects an unfinished bootstrap rather than silently
resuming it. Completed bootstraps may continue through either constructor.

`bootstrapProgress()` returns immutable **durable group status**, keyed by logical
partition, with `BootstrapProgress(targetOffset, complete, validUntil)`. Pending valid
entries report their database deadline; `expired` means unfinished but no longer
valid at observation time. Completed entries have no deadline and never expire.
An expired entry is not completion, even when its durable cursor equals its target.
Status is an observation,
not ownership authority or proof of this process's local state. Missing entries mean
no bootstrap or an explicitly reset partition. Require all expected partitions as
well as every completion flag before interpreting whole-group initial readiness;
`all` on an empty/incomplete map is insufficient. Status queries open/close a short
transaction and are optional; callers can request them at their chosen cadence.

## Why a captured offset alone is insufficient

Suppose the base has `a@0,b@1`, and B=2. Before the next poll, publishing and compaction
replace them with `a@2,b@3`. A count-one poll returns `a@2`, advancing to 3>=B, although
empty application state still lacks b. Reading only offsets below B would omit both.
Waiting for ordinary empty polls can instead chase an indefinitely growing end.
An existing valid materialization can continue through this movement; a finite
bootstrap-completion claim needs a stronger contract.

V9 adds `bootstrap_target` and `bootstrap_complete` on existing assignment/progress
rows; V10 adds nullable `bootstrap_valid_until` and indexes protected unfinished
targets. Existing V9 unfinished prefixes receive one hour at upgrade without changing
their progress. An unfinished protected B **caps compaction of that partition at B**,
taking the minimum across protected groups. Compaction can still fold/reclaim covered prefixes and work on
other partitions/topics. Publishers never consult the cap and continue allocating
and inserting normally. No base copies, per-key bootstrap tables, MVCC generations,
retained snapshots, or transactions across application processing are introduced.

Initiation locks the same topic compaction-controller row used by claim/publication
**before** the existing inactive-reset/group/progress locks. Heads are sampled in
a **new statement after that lock**. Thus F<=B, and every already prepared job's input
end is <=B. New claims see the committed cap and choose an upper end no greater than
it. Completing/aborting a bootstrap only relaxes caps. No active job needs cancellation
or a second ownership/locking protocol. The controller is never held while application
code runs; capture does not lock producer counters or the publisher's topic-row gate.

## Reads, commits, and completion

Pending partitions read the existing snapshot-consistent base/log union bounded by
`cursor <= original offset < B`, preserving increasing offsets, original payloads,
headers, timestamps, and latest tombstones. Limits and oversized-first behavior are
unchanged. Compaction may move a representative forward between polls, but never past
B while it is needed. An unread removed version has a later representative within
the same finite prefix. Original offsets never move backward. These properties and
ordered-prefix reads ensure every required final key value/deletion is represented
before the partition's bootstrap completes.

`ConsumerBatch.bootstrapCompletions` contains partitions whose **explicit batch
commit** will finish their bootstrap. Proof comes from either delivering offset B-1
or a bounded empty scan of the remaining prefix. An empty result caused by byte-budget
deferral is not EOF. Empty and trailing-gap partitions can therefore return a
record-empty completion batch; it is outstanding and must be committed before another
poll. Its exclusive next offset is B. Ordinary empty polls still advance nothing.

Commit revalidates membership/generations with the existing ownership locks and updates
C and completion flags in one transaction, atomically across included partitions.
A bare internal cursor commit cannot cross/finish a pending target without completion
state from the bounded delivery path. Offset equality alone never sets a completion
flag: even B=C=0 starts unfinished. Repeated acknowledged batches remain idempotent
while ownership is valid. There is no automatic commit of application work.

A successful completion releases that partition's cap; subsequent polls continue at B
and may consume later data while other partitions are still rebuilding. The required
initial boundaries are fixed despite continuous arrivals. Each partition reconstructs
its captured prefix before continuation; this is not a frozen whole-topic image or a
snapshot of arbitrary external application state.

Fully covered raw windows can be reclaimed during bootstrap: their logical records
are already represented by base/F. A window spanning an unfinished cap remains until
its full sealed end is folded. Existing reader snapshots drain through the established
detach/finalize protocol. Reclamation changes neither C nor replay floor D. Latest
tombstones and old live base values remain available even after their source tables
are gone. Current compacted replay floors stay zero.

## Failures and operational tradeoffs

On crash, cancellation, shutdown, or reassignment, unfinished targets and acknowledged
progress persist. Recover **the corresponding durable application state** before
explicit resume. If that state is lost or uncertain, stop all members, clear/rebuild
it, and start a new bootstrap from zero. Do not infer local state from a completion
flag left by an earlier process. Group fencing protects database progress; applications
must also prevent revoked/in-flight workers from corrupting external materialization.
Processing/side effects and offset commits are not automatically atomic or exactly once.

A stale returned batch fails safely after ownership transfer. Rollback leaves progress
and completion unchanged. An ambiguous start/commit response requires inspection and
an explicit recovery decision; the library never blindly retries application work.
Completion metadata is atomic with progress, including record-empty batches.

`Jpgmq.resetOffsets` retains its inactive-owner restrictions and earliest/latest targets.
It **aborts** bootstrap on selected partitions, clearing their target/completion state
and releasing only their caps. Other partitions are unchanged. Aborted/missing entries
are not successful bootstrap completion. Start a new whole-group bootstrap if rebuilding
from empty again; resume rejects an incomplete group bootstrap definition.

## Bounded validity and renewal

Each unfinished partition receives **one hour** of validity from PostgreSQL server
time at initiation. Membership expiry does not itself invalidate bootstrap: a crash
can be recovered within the remaining interval if the materialized state is available.
Joining, heartbeating, polling, and committing partial batches do not extend the deadline.

For longer rebuilds, explicitly call `consumer.renewBootstrap()` well before expiry.
It extends only that member's currently owned unfinished partitions to at least one
hour from database time and returns their new deadlines. Completed/unassigned partitions
are omitted. Renewal acknowledges no application work and is allowed with an outstanding
batch. Call it periodically during lengthy processing as well as between batches;
foreground methods on one consumer must not run concurrently. There is no maximum
rebuild duration if it keeps renewing. This fixed policy adds no configuration or
heartbeat service. Explicitly renewing forever can intentionally retain history forever.

After expiry, new reads, commits (including outstanding completion batches), resume,
and renewal fail with `BootstrapExpiredException(group, partitions)`. These are terminal
consumer failures. Expiration does not advance C, mark completion, reset application
state, or alter other groups/partitions. A member acquiring an expired partition also
fails; a valid unrelated partition is not invalidated. Stop all affected group members,
clear/rebuild application state, and call `Consumer.bootstrap(...)` for a new whole-group
boundary. Never resume expired progress, even if its source records still happen to exist.

Every compaction claim invalidates up to 1,000 expired protections under its topic
controller, using assignment-row `FOR NO KEY UPDATE SKIP LOCKED`, and durably clears
their deadlines. Pending target plus NULL deadline means permanently invalid, not complete.
The cap query ignores only these durably invalidated entries: a wall-clock filter alone
would release a prefix while an already validated operation was using it. No external
scheduler or cleanup script is required; the [embedded lifecycle](maintenance.md)
invokes compaction/expiration for expired protections, or internal tools may do so explicitly.
One call returning no job need not mean no future work: another bounded pass may still
need to release expired caps, or a transaction may currently pin one.

Reads, commits, and renewal lock requested assignment rows in partition order, then
validate server time in a **new statement after all lock waits**, never using a stale
time expression evaluated before waiting. Their short transaction pins the cap until
commit/rollback. An operation validated before its deadline may finish after it;
invalidation skips its locked rows and retains their caps. If expiry/invalidation wins,
the new operation fails. Renewal cannot resurrect an expired or cleared deadline.
Completion clears validity atomically with C/completion and permanently releases its cap.
No transaction/lock is held across application processing. Caller-held or stalled
in-flight transactions can delay release, just as they can delay ownership transfer;
this is distinct from abandoned durable intent and requires ending the transaction.

Rollback restores the old deadline/cap. Lost start, renewal, invalidation, or completion
commit replies require inspecting durable state from a fresh connection and an explicit
recovery decision; no automatic retry or assumption about external state is made.
Renewal errors fail the consumer, even if the extension may have committed. A fresh
explicit resume remains possible only if the required state exists and validity remains.

V11 captures the distinct deletion-history boundary H on each unfinished bootstrap.
A fresh empty-state rebuild may read below H with that qualification; valid unfinished
protection defers tombstone expiration for the partition. Completion clears qualification
atomically with C=B>=H. Physical replay floors on compacted topics remain zero, even
when H advances. B/completion alone cannot qualify lost deletion history, and an
ordinary EARLIEST reset grants no bootstrap authority. See the expiration protocol for
continuation failures, explicit rebuild recovery, and deliberately lossy LATEST resets.

## Privileges and measured overhead

Core operations need ordinary ownership/privileges on jpgmq's schema objects, not
superuser, extensions, monitoring privileges, server tuning, or services. The integration
suite initializes and exercises bootstrap/publishing/compaction/rotation/reclamation as
a non-superuser with no CREATE DATABASE/ROLE, replication, or bypass-RLS privileges,
with database CREATE revoked after precreating its owned schema. Only built-in plpgsql
is installed. Administrative fixture database/role creation and fault injection are
not runtime requirements.

The focused two-partition diagnostic (PostgreSQL 18.6 Alpine 3.24, JDK 25.0.4,
Compose tmpfs) uses one connection at a time and retains **zero**
between foreground calls. Heartbeats were not due during this short measurement;
normal concurrent membership maintenance can still require a second connection.
Explicit SQL-statement counts are recorded in the diagnostic below. Driver/transaction-control
messages are additional. Inspection adds its SELECT plus the existing transaction setup;
there is no per-record ownership query. Pending bootstrap polls acquire assignment rows
and validate validity once per transaction; initialization already locks those rows.
Pending bootstrap commits validate lifetime before checking deletion-history validity;
this adds one statement to the earlier diagnostic's commit counts. Ordinary continuation
polls and commits gain no round trips. Explicit renewal uses a short transaction; it is
not part of automatic membership maintenance. No producer SQL changed. Compaction adds
one bounded invalidation statement per claim plus the indexed minimum-target lookup.

Among 1,000 ordinary groups plus one bootstrap, the cap query used an index-only scan
of `group_assignments_bootstrap`; a recorded warm diagnostic was about 0.05 ms.
[Raw plan](../benchmarks/bootstrap-cap-plan.txt) and
[statement/connection counts](../benchmarks/bootstrap-overhead.txt) are diagnostics,
not throughput/capacity estimates. Bootstrap target/completion add two columns per assignment and index
entries only for protected unfinished partitions; no retained-keyspace copy occurs.
Validity adds one nullable timestamp per assignment. Retained-log growth within the
validity interval is workload-dependent; expiration bounds protection lifetime, not bytes.

The locking/time protocol follows PostgreSQL 18's
[row locks](https://www.postgresql.org/docs/18/explicit-locking.html),
[READ COMMITTED statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html),
and [server wall-clock semantics](https://www.postgresql.org/docs/18/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT).
