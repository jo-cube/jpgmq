# Tombstone expiration and deletion-history validity

`TombstoneExpiration.expire(dataSource, topic, partition, maxRecords=1000)` is internal,
explicit maintenance. It expires at most 1,000 latest base tombstones in one logical
partition. The connection overload stages the same operation in a caller-managed
READ COMMITTED transaction; the caller must commit or roll back and close its connection.
The [embedded lifecycle](maintenance.md) schedules it automatically; there is no public
administration framework. Unlimited retention never expires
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
   Delete only those whose original append age satisfies finite retention, using
   PostgreSQL statement time and numeric age arithmetic (safe for huge durations).
5. Publish the maximum removed offset + 1 monotonically into H; commit removal and H
   together. F, D, producer heads, group progress, and historical raw rows are unchanged.

V11 adds a partial base index `(partition_id,appended_at,record_offset) WHERE value IS NULL`
for existing and future compacted topics. Selection bounds scanning as well as deletions;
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

## Continuation, bootstrap, and recovery

Ordinary reads/commits require C >= H in addition to the physical floor. Validation
uses durable **starting** progress, not a batch's requested end. A stale batch cannot
bridge newly expired deletion history by acknowledging a higher offset. Empty polls
also validate. Violations raise `DeletionHistoryGapException` with topic, partition,
position, H, and public consumer group/committed position context. The instance fails
terminally; progress is never silently reset. A successful earlier transaction may
finish while expiration waits for its lock, but no transaction spans application work.

To rebuild, stop the group's consumers, clear/rebuild its external materialization,
then use `Consumer.bootstrap(...)`. It captures the current H in
`group_assignments.bootstrap_deletion_offset` atomically with B and validity, while
starting C at zero. Pending replay below H is authorized only for that captured H
and a valid protected bootstrap. Expiration is deferred throughout the partition's
unfinished valid rebuild, so publication cannot remove required deletion information.
Compaction still respects B and may fold covered prefixes; raw windows may be reclaimed.
Original live records/tombstones below H are delivered in offset order with normal limits.
Sparse/empty suffixes still need an explicit completion-batch commit. At completion,
C=B>=H and qualification/deadline are cleared atomically; normal continuation resumes.

Crash/reassignment reloads the same durable qualification and progress, without
assuming external state survived. Explicit resume requires that state to exist and
bootstrap validity to remain valid. After deadline expiration, stale operations fail
and maintenance can release protection. A fresh empty-state rebuild captures the new H.

EARLIEST initialization/reset retains its existing C=D meaning, and reset clears
bootstrap qualification. It does **not** assert empty external state or authorize
reconstruction after H>0; ordinary consumption from such a position fails explicitly.
Use explicit bootstrap instead. LATEST reset selects the committed producer end and
permits continuation, deliberately skipping history; it does not repair external state.
Neither completed bootstrap metadata nor a valid cursor proves an application's local
state exists. No exactly-once or external-side-effect guarantee is added.

Enable expiration only after upgrading all consumer/maintenance processes to this
protocol. Older readers/committers do not validate H; mixed-version expiration is
unsafe. V11 builds each partial index once over its existing base at migration time;
allow for ordinary index-build locks and work on large deployments.
Each build reads the populated base once and creates entries only for tombstones;
it does not rewrite live tuples. Ordinary CREATE INDEX takes SHARE on the base,
blocking base writers but permitting direct base SELECTs. V11's earlier metadata
ALTERs retain ACCESS EXCLUSIVE locks until **all** base indexes finish, so library
polling/commits and maintenance can wait across topics throughout migration. Existing
topic append publishing uses different tables; topic creation may also wait. Treat
this as a coordinated startup upgrade, with runtime consumers/maintenance stopped.
Failure rolls back the new columns, function replacement, earlier indexes, and V11
history together; fix the cause and rerun initialization, without repair or partial-index
cleanup. Larger retained bases increase startup scan time and index/WAL space needs.

The tests use ordinary schema-owner privileges, no extensions or privileged monitoring.
See the [small disk-backed diagnostic](../benchmarks/tombstone-expiration.md).
PostgreSQL's [row-lock rules](https://www.postgresql.org/docs/18/explicit-locking.html),
[statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html), and
[server time](https://www.postgresql.org/docs/18/functions-datetime.html#FUNCTIONS-DATETIME-CURRENT)
underpin the protocol. Deleted base/TOAST tuples use ordinary
[vacuum cleanup](https://www.postgresql.org/docs/18/routine-vacuuming.html); expiration
does not promise an immediate filesystem-size reduction.
