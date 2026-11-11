# Bounded compaction and ordered replay

Compaction is internal maintenance, with no scheduler or public administration API.
`Compaction.compact(dataSource, topic)` prepares and publishes at most one bounded
job, returning its identity and source/key counts, or null if no job was published.
A competing worker may have completed that job; null is not a permanent EOF signal.
The caller retains the DataSource. Borrowed connections are closed after each phase.

Only compacted topics participate. Input is the oldest sealed window with uncovered
partition offsets whose **seal age** satisfies the finite configured retention period,
using PostgreSQL time. The oldest uncovered input is selected before checking its
age, so a non-monotonic server clock cannot cause a prefix to be skipped. This
conservative delay protects superseded tombstones too.
`retention=null` retains its established unlimited-history meaning and does not fold
windows. Active and prepared windows are never input. Publishing is unchanged.

## Storage and bounded jobs

V8 creates a logged `jpgmq.compacted_<topic-id>` table for each compacted topic,
including existing topics. It stores the original partition, offset, non-null binary
key, nullable value, encoded headers, and append timestamp. A primary key on
`(partition_id,record_offset)` supports ordered replay. The nonunique index on
`(partition_id,sha256(key))` narrows replacement lookups, followed by **complete bytea
key equality**. Hashes are not identities; arbitrary binary/wide keys remain supported.
No large payloads are included in indexes. Null values are retained tombstones.

`compaction_frontiers` stores one exclusive folded end F per logical partition.
`compaction_state` holds one monotonic job identity per topic, with
`idle -> building -> ready -> published` states and fixed source/range metadata.
`compaction_candidates` stores only original-record references, not payload copies.
Unlike the broader design proposal, a job selects just **one logical partition**;
its start/end/target therefore live on the job rather than pending targets on every
frontier row. This bounds staging and locking without a separate range table.

Each job selects at most **1,000 source records / 8 MiB** of raw key, value and encoded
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

No DDL, source-record updates, raw-window reclamation, replay-floor advancement,
tombstone expiry, or background jobs are part of this implementation. All raw windows
remain attached; compaction adds storage until a later milestone implements safe
physical reclamation. Existing non-compacted retention remains separate.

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
A delivered batch may be acknowledged after its source version is superseded; the
replacement remains ahead of its exclusive end. This is eventual keyed-state
continuity, not preservation of each intermediate event.

Latest tombstones remain indefinitely, preventing deleted values from reappearing.
A later non-null record resurrects its key normally. Replay floor D stays zero for
compacted topics; F is not D or durable group progress C. EARLIEST starts at zero;
LATEST samples the committed producer end on first initialization. Existing public
consumers, fencing, explicit commits, restart, and reassignment use the same reader.
No maintenance operation changes C or automatically acknowledges application work.

Replaying from zero into empty keyed state can converge when caught up; there is
no general bootstrap/snapshot or arbitrary application-state reconstruction API. Resuming
an existing group assumes its previously materialized state is available to the new
member; a valid cursor does not transfer/reconstruct that state. Explicit EARLIEST
reset plus clearing/rebuilding affected external state is the recovery choice when
that assumption is false. Tombstone expiration must wait for the separate durable
bootstrap/replay-validity protocol in the [design](compacted-storage.md).

See [measurements](../benchmarks/compaction-baseline.md) and
[PostgreSQL statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html).
