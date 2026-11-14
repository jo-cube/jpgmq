# Explicit compacted bootstrap

**Bootstrap starts from empty keyed application state. Continuation resumes existing
materialized state.** A durable cursor alone proves neither that local state exists
nor that an arbitrary cursor can reconstruct it. Bootstrap is available only for
compacted topics; explicitly configured `tombstoneRetention` permits expiration under the protected
[deletion-history protocol](internals/storage.md#deletion-history). Materialized keys are scoped
to (topic, logical partition, binary key), with no cross-partition key ordering.

## Lifecycle

```kotlin
import io.github.jocube.jpgmq.Consumer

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

## Completion boundary

A captured end alone is not completion: compaction could move surviving keys beyond
an ordinary cursor between polls. An unfinished valid bootstrap protects a fixed
prefix, preserving representatives needed for reconstruction without holding an MVCC
snapshot across processing. The [storage protocol](internals/storage.md#bootstrap-protection)
explains the publication/cap proof.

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

Expiration and in-flight operations coordinate through short assignment-locking
transactions. An operation validated before its deadline can finish after it; its
protection remains until the transaction ends. Expiry that wins first rejects the
operation. Renewal cannot resurrect expired protection. No lock spans application
processing. Rollback preserves prior state; lost commit replies require explicit
inspection rather than assumptions about application state.

Initiation captures the distinct deletion-history boundary H on each unfinished bootstrap.
A fresh empty-state rebuild may read below H with that qualification; valid unfinished
protection defers tombstone expiration for the partition. Completion clears qualification
atomically with C=B>=H. Physical replay floors on compacted topics remain zero, even
when H advances. B/completion alone cannot qualify lost deletion history, and an
ordinary EARLIEST reset grants no bootstrap authority. See the expiration protocol for
continuation failures, explicit rebuild recovery, and deliberately lossy LATEST resets.

## Operational cost

Ordinary schema-object ownership is sufficient. Pending bootstrap polls/commits
validate validity once per short transaction; continuation gains no bootstrap-specific
queries. Renewal is explicit, never a heartbeat side effect. Protection stores
assignment metadata instead of copying the keyspace. It bounds lifetime, not retained
bytes. See [storage](internals/storage.md) for locking and invalidation details.
