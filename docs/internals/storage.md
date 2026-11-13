# Storage and replay validity

Compaction is internal maintenance, invoked automatically by the
[embedded lifecycle](maintenance.md) or explicitly by internal tools/tests.
`Compaction.compact(dataSource, topic)` prepares and publishes at most one bounded
job, returning its identity and source/key counts, or null if no job was published.
A competing worker may have completed that job; null is not a permanent EOF signal.
The caller retains the DataSource. Borrowed connections are closed after each phase.

Only compacted topics participate. Input is the oldest sealed window with uncovered
partition offsets whose **seal age** satisfies `compactionLag` (zero by default),
using PostgreSQL time. The oldest uncovered input is selected before checking its
age, so a non-monotonic server clock cannot cause a prefix to be skipped. This
conservative delay applies to every input record, including superseded versions. Unfinished [bootstrap](../bootstrap.md)
targets also bound claimed partition ranges, preserving their closed replay prefix.
Protections expire after one hour unless explicitly renewed by their owner. Each claim
durably invalidates up to 1,000 expired protections, skipping in-flight locked rows and
keeping their caps until those transactions finish. Only durable invalidation releases
a cap; deadlines are not filtered directly in the range query. Expiry never completes
bootstrap or changes group progress. See the bootstrap lifecycle for fresh-rebuild recovery.
`tombstoneRetention=null` retains deletion history indefinitely without disabling folding
or source reclamation. Active and prepared windows are never compaction input. Publishers use their own append transaction.

## Storage and bounded jobs

Topic creation establishes a logged `jpgmq.compacted_<topic-id>` table for each compacted topic.
It stores the original partition, offset, non-null binary
key, nullable value, encoded headers, and append timestamp. A primary key on
`(partition_id,record_offset)` supports ordered replay. The nonunique index on
`(partition_id,sha256(key))` narrows replacement lookups, followed by **complete bytea
key equality**. Hashes are not identities; arbitrary binary/wide keys remain supported.
No large payloads are included in indexes. Null values are tombstones; explicitly age-limited
latest tombstones can expire through the separate [expiration protocol](#deletion-history).
A partial age-ordered index supports this bounded operation.

`compaction_frontiers` stores one exclusive folded end F per logical partition.
`compaction_state` holds one monotonic job identity per topic, with
`idle -> building -> ready -> published` states and fixed source/range metadata.
`compaction_candidates` stores only original-record references, not payload copies.
A job selects just **one logical partition**;
its start/end/target therefore live on the job rather than pending targets on every
frontier row. This bounds staging and locking without a separate range table. An unfinished bootstrap
can cap a job's end inside its sealed source; full physical-window coverage is still
checked against the separate `window_partition_ends` metadata before reclamation.

Each job selects at most **10,000 source records / 8 MiB** of raw key, value and encoded
header bytes. One oversized first record is allowed for progress. The byte prefix is
chosen before full keys are fetched/sorted; the latest original offset per exact key
wins within that prefix. A nonempty prefix ends at its last included offset + 1.
An exhausted immutable source can advance to its recorded sealed end across gaps.
These are work bounds, not hard transaction latency/WAL/memory guarantees: a single
oversized record, wide-key comparison, and replacing old large TOAST values still cost
resources. Partition frontiers advance independently; jobs serialize per topic.

## Preparation and atomic publication

1. A short transaction locks the separate topic compaction-control row and claims a
   source partition/range. It never locks the publisher's topic row or partition heads.
2. Input sizing and exact-key winner selection run **without coordination locks**.
   A short transaction rechecks the job ID, stores candidates, and marks it ready.
   Competing preparers may repeat that bounded read; only the current job can become
   ready. Preparation never changes the base, F, replay floors, or group progress.
3. Publication locks **control -> source-window metadata -> selected frontier**, in
   that order, in a caller-managed READ COMMITTED transaction. It checks the ready
   identity and expected start, deletes only matching base keys, copies winner records
   from the immutable child table, advances F, and marks the job published.
   **COMMIT publishes base and F together.** Rollback restores both old values.

`prepare(dataSource, topic)` and `publish(connection, topic, job)` expose those internal
phases for testing/maintenance orchestration. Publication never commits/closes the
caller connection; the caller must roll back an unsuccessful transaction and finish
promptly. It returns false for an already published/superseded job. Job ID exhaustion
fails rather than wraps. SQL/connection errors propagate; there are no automatic
retries or producer-style outcome claims. After a lost commit response **or cleanup
error**, inspect/reinvoke the same identity: durable published state makes that retry
a no-op. Do not infer rollback from a transport exception. A failed building/ready
job can be prepared/published again from its immutable source. Candidate cleanup and
claiming its replacement commit together.

## Physical source reclamation

`Retention.reclaim(dataSource, topic)` is the shared internal entry point for both
window policies; it processes at most one window. For a compacted topic it locks the
oldest outstanding sealed/reclaiming window using the existing metadata row gate.
A sealed window must have complete partition-end/frontier metadata, have
**every F[p] >= sealed end[p]**, and have no
building/ready job requiring that source. Empty partitions/windows use their recorded
ends too. Source reclamation is independent of tombstone lifetime. Active/prepared or uncovered windows
remain intact, and a locked oldest window cannot be skipped for a later one.

`Retention.prepareReclamation(connection, topic)` stages eligibility in a caller-owned
READ COMMITTED transaction. Compacted eligibility marks `sealed -> reclaiming`;
**it changes neither replay floors D nor group positions C**. Commit this transition
before attempting physical DDL. `publishFloor` remains the non-compacted invalidation
operation and never advances compacted floors. One shared physical path and window
lock prevent independent maintainers from racing the same source.

The coverage/job check uses one plain statement snapshot after locking the window.
It never locks the compaction controller or frontier rows. Publication already commits
base/F/status together and holds that source window lock. Once covered, monotonic F
prevents a new job from claiming that source; a pending valid job cannot lose its
records. Already published candidate references may outlive the physical table;
stale publication tokens return false before accessing it. A duplicate preparer
paused before opening its input can encounter a missing source after another worker
finishes and reclaims its job; that SQL error propagates, and reinvocation consults
the durable job state. It cannot publish an obsolete delta.

The existing catalog-aware cleanup then locks only that window, runs **DETACH
PARTITION CONCURRENTLY** on a separate auto-commit connection, and drops the detached
table with `reclaimed` metadata in one transaction. Interrupted detach is recognized
through `pg_inherits.inhdetachpending` and resumed with **FINALIZE on the guard's own
connection**; a separate guard transaction would itself be an older snapshot blocking
FINALIZE. A detached or already missing table is also recoverable. Rollback restores
DROP/completion metadata together; a lost commit response requires inspecting durable
state or reinvoking the idempotent operation. There are no automatic SQL retries.
Completed window identities/partition ends remain only while needed for boundary or
job recovery, then [bounded metadata pruning](maintenance.md#metadata-lifecycle) removes them.

Readers with a prepublication snapshot finish before concurrent detach drains their
old parent-table use. New statement snapshots see published base/F and need no records
from the obsolete window, including cursors far below F. Reclamation itself changes
no logical replay result, so it raises no retention gap and invalidates no outstanding
batch solely because a source disappeared. Newer publishing and valid reads continue.
DDL can serialize with other partition DDL; old transactions/snapshots can delay detach
or FINALIZE. Use appropriate caller database/network timeouts and prompt transactions.
Cleanup never takes a compaction controller/frontier lock while waiting, avoiding a
cycle with a compactor preparing/publishing a newer source.

No source records are deleted individually, and raw-table reclamation needs no log
vacuum. Base replacement still creates MVCC/TOAST churn requiring normal vacuum.
The embedded lifecycle schedules bounded [tombstone expiration](#deletion-history), which deletes
only base tombstones and publishes its separate deletion-history boundary atomically.
See [performance evidence](../../benchmarks/README.md) and
[PostgreSQL's detach contract](https://www.postgresql.org/docs/18/sql-altertable.html).

## Replay and application state

One reader SQL statement obtains F and merges **base offsets below F** with **recent
log offsets at/above F**, both at/after the inclusive cursor. Each source produces an
indexed count-bounded prefix before ordered merge/byte sizing and selected payload
lookups. Both phases share that statement snapshot; F is never cached between SQL
statements. Before publication readers see the old base and old F; after publication
they see both new versions. PostgreSQL MVCC also preserves old versions for an open
reader snapshot. Reads do not lock base/frontier rows.

Existing count/byte/oversized policies and exclusive-next semantics remain: the next
cursor is the last returned original offset + 1; empty reads preserve it. Sparse
offsets are expected. A moved record keeps its offset, so an uninterrupted cursor
sequence does not deliver it twice. Removed representatives have later same-key
representatives; a consumer below F can continue toward the current keyed state as
F advances between polls. This preserves **keyed state**, not every historical event
or intermediate deletion side effect, nor a frozen multi-poll/topic-wide snapshot.

For a valid incremental state at cursor C, any unread representative removed by a
later publication has a successor at a greater original offset. If that successor
is also superseded before the next poll, the chain still ends at a surviving value
or latest tombstone ahead of C. Count/byte limits return ordered prefixes, so they
cannot advance C past that chain without delivering its then-visible representative.
A delivered batch may be acknowledged after its source version is superseded: it
either already includes the successor or an unread successor remains at/after its
exclusive end. This is eventual keyed-state
continuity, not preservation of each intermediate event.

Latest tombstones remain until explicit eligible expiration; a validity boundary then
rejects lagging continuation rather than resurrecting deleted state. A later non-null
record resurrects its key normally. Physical replay floor D stays zero for
compacted topics; F is not D or durable group progress C. EARLIEST starts at zero;
LATEST samples the committed producer end on first initialization. Existing public
consumers, fencing, explicit commits, restart, and reassignment use the same reader.
No maintenance operation changes C or automatically acknowledges application work.

Replaying from zero into empty keyed state can converge when caught up; an
[explicit bounded bootstrap](../bootstrap.md) captures fixed ends and caps compaction
while valid and unfinished. The ordinary EARLIEST path has no completion contract. Resuming
an existing group assumes its previously materialized state is available to the new
member; a valid cursor does not transfer/reconstruct that state. Stop consumers,
clear/rebuild external state, and start explicit bootstrap when that assumption is
false. EARLIEST reset alone does not qualify replay after deletion-history expiration.
The [implemented validity protocol](#deletion-history) distinguishes those cases.

See [performance evidence](../../benchmarks/README.md) and
[PostgreSQL statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html).
The [performance evidence](../../benchmarks/README.md) separates
live keyspace, MVCC/TOAST churn and normal vacuum reuse; physical files need not
shrink after compaction.


## Physical retention floors

For non-compacted topics, a sealed window is eligible only after a complete retention
period since sealing, conservatively preserving every record's minimum append lifetime.
Active, prepared, non-expired and unlimited-history windows remain. Maintenance takes
the oldest outstanding window and does not wait for lagging consumer groups.

Before physical detach, a transaction locks the candidate window and replay-validity
rows in partition order, publishes each floor D from the sealed exclusive ends, and
marks the window reclaiming. Floors never move backward and empty ranges need no
write. Reads and progress commits hold shared validity locks, so floor publication
waits for an already validated transaction and stale batches cannot bridge invalid
history. The invalidation commits before the catalog-aware detach/drop protocol above.
A crash after publication can leave extra physical history but cannot silently make
removed history appear replay-valid. Group progress is never reset automatically.

## Bootstrap protection

A fresh bootstrap locks the topic compaction controller before inactive-group/progress
locks, then captures committed ends B in a new statement. Thus F<=B, including already
prepared input. Unfinished valid targets cap later jobs at their per-partition minimum
B. No transaction or snapshot survives application processing; publishing never takes
this cap lock. A version removed before a later bounded poll has a successor within
the protected prefix, so ordered-prefix scans cannot silently skip necessary state.

Completion requires an explicit delivery proof: B-1 was delivered, or a bounded scan
established EOF in the remaining prefix. Byte-budget deferral is not EOF. Progress
and completion commit atomically under ownership fencing, including empty completion
batches. Cursor equality alone cannot complete a rebuild. Reset aborts selected
protections; it is not completion.

Unfinished validity lasts one hour of database time and can be renewed explicitly.
Membership expiry alone does not invalidate bootstrap. Compaction/expiration clears
up to 1,000 expired deadlines under the controller with assignment-row
`FOR NO KEY UPDATE SKIP LOCKED`. Only durable invalidation releases a cap; filtering
by wall time directly would race an already validated operation. Reads, commits and
renewals lock assignment rows in partition order and validate time in a new statement
**after** waits. A transaction validated before expiry pins protection until it ends;
invalidation skips it. Expired/cleared deadlines cannot revive. Rollback restores the
cap and renewal state, while ambiguous outcomes require explicit inspection.

Captured deletion-history qualification authorizes a protected empty-state rebuild
below H. Valid unfinished protection blocks tombstone expiration on its partition;
completion clears qualification/deadline atomically with C=B>=H. The application
contracts for state recovery and renewal are in [bootstrap](../bootstrap.md).

## Deletion history
`TombstoneExpiration.expire(dataSource, topic, partition, maxRecords=1000)` is internal,
explicit maintenance. It expires at most 1,000 latest base tombstones in one logical
partition. The connection overload stages the same operation in a caller-managed
READ COMMITTED transaction; the caller must commit or roll back and close its connection.
The [embedded lifecycle](maintenance.md) schedules it automatically; there is no public
administration framework. `tombstoneRetention=null` never expires
tombstones. Latest non-null values survive until replaced/deleted.

## Distinct positions

- F: exclusive compaction frontier, dividing base from uncompacted append log.
- D: physical retention replay floor (`replay_floors.next_offset`), still zero on
  compacted topics. Compacted-window reclamation changes neither D nor consumer progress.
- H: exclusive deletion-history boundary (`replay_floors.deletion_offset`). A removed
  tombstone at offset x publishes `H=max(H,x+1)`; `0 <= H <= F <= producer end`.
- C: a group's durable exclusive next offset, with its existing ownership generation.
- B: a bootstrap's fixed required end, plus its captured H and bounded validity.

H and D share the existing per-partition lock row but remain separate columns and
contracts. H conservatively invalidates continuation positions below it even if
some older tombstones remain. It does not promise all records at/above H exist, and
it is not a suitable starting offset for rebuilding: surviving live base records
can have original offsets far below H.

## Atomic maintenance

1. Lock the existing topic compaction controller, validating topic definition and isolation.
2. Invalidate up to 1,000 expired bootstrap protections using the established assignment
   row locks/SKIP LOCKED protocol. If any unfinished protected bootstrap remains on
   this partition, return without deleting tombstones. A locked expired protection
   still protects until its transaction finishes and a subsequent pass invalidates it.
3. Lock this partition's replay-validity row FOR UPDATE. Reads/commits hold FOR SHARE
   through their short transaction, so deletion waits for validated operations. No
   assignment/group locks are acquired after this gate.
4. In a new statement, select an indexed oldest prefix of at most maxRecords tombstones.
   Delete only those whose original append age satisfies `tombstoneRetention`, using
   PostgreSQL statement time and numeric age arithmetic (safe for huge durations).
5. Publish the maximum removed offset + 1 monotonically into H; commit removal and H
   together. F, D, producer heads, group progress, and historical raw rows are unchanged.

Each compacted base has a partial index `(partition_id,appended_at,record_offset) WHERE value IS NULL`
created with the topic. Selection bounds scanning as well as deletions;
no payload copying or unrelated-key rewriting occurs. A large key/header or lock wait
can still make a bounded operation expensive. Metadata locks and compaction publication
serialize per topic; publishers do not take these locks. Unrelated topics are independent.

Prepared compaction remains safe: its input begins at the already published F. An
expired base tombstone has offset < F; no current/future job can read that old source
range again. Retrying an old published job is already fenced by job identity. Newer
values or tombstones for the same exact binary key are legitimate later versions.
Raw records below F remain excluded from combined replay even before window reclamation.

Rollback and failures before commit (including SQL cancellation/backend loss) restore
both deletion and H. A lost commit reply or cleanup error can follow a committed operation:
inspect durable metadata or retry maintenance against
current state. Repetition is safe; it cannot lower H or resurrect old versions. A retry
may expire another bounded prefix rather than return the first call's original count.

## Continuation and recovery

Ordinary reads and progress commits validate their durable starting C against both D
and H under shared validity locks. An outstanding batch cannot acknowledge a newer end
to cross newly invalid history, and empty polls also fail explicitly. An operation
validated before expiration may finish while expiration waits; no authority transaction
spans application work.

A fresh bootstrap captures H with B and its deadline while starting C=0. Qualification
and valid protection permit ordered replay of old surviving base records below H;
the partition's deletion history cannot expire mid-rebuild. At completion C=B>=H and
qualification clears atomically. Reset clears qualification. EARLIEST alone chooses D
and grants no reconstruction authority; LATEST deliberately skips history without
repairing external state. See [consumer recovery](../consuming.md) and
[bootstrap](../bootstrap.md). Mixed-version access is unsupported.

Deleted base and TOAST tuples use ordinary
[vacuum cleanup](https://www.postgresql.org/docs/18/routine-vacuuming.html); expiration
does not promise an immediate filesystem-size reduction.
