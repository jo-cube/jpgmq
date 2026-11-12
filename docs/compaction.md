# Bounded compaction and ordered replay

Compaction is internal maintenance, invoked automatically by the
[embedded lifecycle](maintenance.md) or explicitly by internal tools/tests.
`Compaction.compact(dataSource, topic)` prepares and publishes at most one bounded
job, returning its identity and source/key counts, or null if no job was published.
A competing worker may have completed that job; null is not a permanent EOF signal.
The caller retains the DataSource. Borrowed connections are closed after each phase.

Only compacted topics participate. Input is the oldest sealed window with uncovered
partition offsets whose **seal age** satisfies the finite configured retention period,
using PostgreSQL time. The oldest uncovered input is selected before checking its
age, so a non-monotonic server clock cannot cause a prefix to be skipped. This
conservative delay protects superseded tombstones too. Unfinished [bootstrap](bootstrap.md)
targets also bound claimed partition ranges, preserving their closed replay prefix.
Protections expire after one hour unless explicitly renewed by their owner. Each claim
durably invalidates up to 1,000 expired protections, skipping in-flight locked rows and
keeping their caps until those transactions finish. Only durable invalidation releases
a cap; deadlines are not filtered directly in the range query. Expiry never completes
bootstrap or changes group progress. See the bootstrap lifecycle for fresh-rebuild recovery.
`retention=null` retains its established unlimited-history meaning and does not fold
windows. Active and prepared windows are never input. Publishing is unchanged.

## Storage and bounded jobs

Topic creation establishes a logged `jpgmq.compacted_<topic-id>` table for each compacted topic.
It stores the original partition, offset, non-null binary
key, nullable value, encoded headers, and append timestamp. A primary key on
`(partition_id,record_offset)` supports ordered replay. The nonunique index on
`(partition_id,sha256(key))` narrows replacement lookups, followed by **complete bytea
key equality**. Hashes are not identities; arbitrary binary/wide keys remain supported.
No large payloads are included in indexes. Null values are tombstones; finite-retention
latest tombstones can expire through the separate [expiration protocol](tombstone-expiration.md).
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
A sealed window must meet its finite seal-age retention period, have complete
partition-end/frontier metadata, have **every F[p] >= sealed end[p]**, and have no
building/ready job requiring that source. Empty partitions/windows use their recorded
ends too. Unlimited history is not reclaimed. Active/prepared or uncovered windows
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
The embedded lifecycle schedules bounded [tombstone expiration](tombstone-expiration.md), which deletes
only base tombstones and publishes its separate deletion-history boundary atomically.
See [reclamation measurements](../benchmarks/compacted-reclamation-baseline.md) and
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
[explicit bounded bootstrap](bootstrap.md) captures fixed ends and caps compaction
while valid and unfinished. The ordinary EARLIEST path has no completion contract. Resuming
an existing group assumes its previously materialized state is available to the new
member; a valid cursor does not transfer/reconstruct that state. Stop consumers,
clear/rebuild external state, and start explicit bootstrap when that assumption is
false. EARLIEST reset alone does not qualify replay after deletion-history expiration.
The [implemented validity protocol](tombstone-expiration.md) distinguishes those cases.

See [measurements](../benchmarks/compaction-baseline.md) and
[PostgreSQL statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html).
The [storage amplification study](../benchmarks/storage-amplification.md) separates
live keyspace, MVCC/TOAST churn and normal vacuum reuse; physical files need not
shrink after compaction.
