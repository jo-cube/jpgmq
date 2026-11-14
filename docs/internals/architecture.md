# Storage and transaction architecture

The [versioned schema](../../src/main/resources/jpgmq/db/migration/)
is managed exclusively by jpgmq. Applications provide a `DataSource`; PostgreSQL
supplies durability, time, locks and coordination. Direct writes to managed objects
can bypass the protocol and are unsupported. All runtime functions are invoker-rights
functions; ordinary schema-object ownership is sufficient, without extensions or tuning.

## Metadata and runtime storage

| Objects | Purpose |
| --- | --- |
| `topics`, `partition_offsets` | Fixed topic definition, active window identity, transactional per-partition ends |
| `storage_windows`, `window_partition_ends` | Physical lifecycle and exclusive committed ends at sealing |
| `consumer_groups`, `group_members`, `group_assignments` | Group configuration, leased membership, fenced ownership and durable progress/bootstrap |
| `replay_floors` | Distinct physical replay floor D and deletion-history boundary H per partition |
| `compaction_frontiers`, `compaction_state`, `compaction_candidates` | Folded ends F, one bounded durable job per topic and exact source references |
| `maintenance_topics` | Per-topic maintenance lease, generation, due time and recovery diagnostics |

New-topic triggers create `topic_<id>`, its initial physical partition
`topic_<id>_w0`, maintenance metadata, and (for compacted topics) `compacted_<id>`.
Inserting logical partition counters creates their replay floors and compacted
frontiers/controller. All these objects and the topic definition commit or roll back
together. The active-window foreign key is initially deferred because its AFTER INSERT
trigger creates the referenced first window. A partial unique index allows at most
one active window per topic.

The log parent is range-partitioned by `window_id`. Logical partitions share a window;
physical partition count is independent of logical partition count. Its primary key
`(partition_id,record_offset,window_id)` supports sequential reads. PostgreSQL requires
a partitioned unique key to include the physical partition key, so global logical-offset
uniqueness relies on the transactional allocator. No additional log key index is needed.

Keys/values are `bytea`; compacted keys are NOT NULL. Null values are tombstones.
Headers use an ordered binary frame: version byte 1, big-endian int32 count, then
int32 UTF-8 name length/name and int32 binary value length/value per header. Repeated
names, NUL names, empty names/values and arbitrary binary values are supported.
The schema checks minimum framing/version; Kotlin encodes and validates lengths.
Append timestamps use PostgreSQL `statement_timestamp()`, not client or commit time.

## Publishing and rotation

Publishing validates/encodes input before acquiring a connection. A short transaction
locks the topic's active pointer `FOR SHARE`, then touched counter rows
`FOR NO KEY UPDATE` in `(topic_id,partition_id)` order. Every requested counter is
validated, including overflow checks, before any counter changes. Bounded multi-row
updates advance up to 1,024 counters per statement, avoiding one UPDATE execution per
partition. Internal allocation and record insertion share that transaction. Multi-row
inserts contain at most 1,024 rows; multiple chunks still commit atomically. Counter
locks last through commit, preventing
later same-partition offsets from committing while earlier ones are pending. Rollback
undoes both records and counters. Independent partitions can progress concurrently.

Offsets start at zero; the last allocatable record offset is `Long.MAX_VALUE-1`.
`Long.MAX_VALUE` remains a valid exclusive end. Retention/compaction may leave gaps;
allocation never reuses them. Input errors fail before publication, exhausted counters
fail rather than wrap, and transport failures never trigger blind retries.

Window provisioning commits separately from activation. A standalone table with
matching constraints/indexes is attached with `ATTACH PARTITION`; the matching range
check avoids scanning existing records. Metadata insertion serializes provisioners,
and DDL/metadata roll back together. Activation locks the topic `FOR NO KEY UPDATE`, waits
for its publishers, then samples committed heads in a fresh statement and records their ends,
seals the predecessor and activates the successor atomically. Explicit target IDs
make repeated attempts idempotent. Readers do not consult the active write pointer.

## Reads and replay validity

`PartitionReader`/`PartitionPoller` are internal. An inclusive start offset selects
an increasing prefix; the exclusive next cursor is **last returned offset + 1**,
never input plus record count. Ordinary empty results preserve cursors. Reads are
bounded to 1–10,000 records and 1 byte–64 MiB (defaults 256 / 1 MiB). Bytes count
key, nullable value and encoded headers, excluding JDBC/JVM/fixed metadata overhead.
One oversized first record is returned alone; it is never skipped for a smaller one.

One SQL statement sizes a count-bounded ordered prefix and fetches only payloads
in its byte-bounded prefix. Compacted reads merge base records below F and log
records at/above F within that **same statement snapshot**. Read validation first
share-locks replay-validity rows in partition order until transaction completion.
An empty poll still validates. No separately sampled end advances an empty cursor.
Public polling additionally holds the group ownership fence on that same connection.

Replay validation also returns a conservative first raw window per requested partition,
in the same batched statement. Let C be the cursor and F0 the observed compaction
frontier (zero on ordinary topics). The highest sealing boundary with end <= max(C,F0)
proves that window and every predecessor irrelevant to the raw scan; its successor
is the lower window bound. With no proof the bound is zero. Historical boundary
pruning can weaken this hint but cannot exclude additional data. No active-window
arithmetic or upper window limit is used.

The following READ COMMITTED record statement may see later rotation, reclamation or
compaction. Newly activated windows have higher IDs and remain included. F cannot
retreat, so a prefix already covered by F0 remains covered by the record statement's
own F/base snapshot. Surviving base records are never filtered by physical window.
Floor locks still prevent retention/deletion invalidation during the read. Bounds
are recomputed for each poll and are not retained over processing, cursor reset or
reassignment; no extra round trip or topic-row lock is needed.

Both raw-table references bind `window_id >= ?`. Inlined parameter aliases permit
planning-time pruning for custom plans and startup pruning for generic plans. The
payload LATERAL includes an optimization barrier (`OFFSET 0`) so it remains a bounded,
parameterized lookup rather than flattening into a parent-wide join. SQL size and
parameter counts do not grow with child counts. See the [polling measurements](../../benchmarks/polling.md).

A poll rotates its first partition for fairness and stages cursor changes until the
whole call succeeds. Each partition statement has its own READ COMMITTED snapshot;
a poll is not a cross-partition atomic image. No transaction survives application
processing or an idle wait. F, D, H, durable C and bootstrap B have distinct meanings;
see [storage](storage.md) and [bootstrap](../bootstrap.md).

## Group authority and durable progress

Group names are globally unique and identify one fixed topic, earliest/latest policy
and lease. Join generates a new UUID and reconciles in one transaction. Reconciliation
locks the group `FOR NO KEY UPDATE`, members in UUID order, then samples server time.
It retains as many owners as possible while counts differ by at most one. Remainder
slots favor existing owners, ties use UUID order, and overloaded members retain lower
partition IDs. Only changed assignments are written. Every owner transfer/revocation
increments its generation; unchanged assignments keep theirs. Overflow aborts.

A heartbeat locks the member before checking `lease_until > clock_timestamp()`;
an expired identity cannot revive. Graceful leave reassigns promptly. Other members'
periodic reconciliation replaces expired members. Closing a JDBC session alone is
not departure. Unrelated groups use different gates.

Ownership validation takes the shared group fence and checks member, partition,
generation and a live lease. Reassignment waits for the same transaction to finish.
A validated short transaction may commit after lease expiry before replacement is
authoritative. Fencing protects database progress, not application work already running.
No authority lock is held while processing records.

`GroupProgress` locks assignment/progress rows in partition order and validates floors
before sampling committed ends in a fresh statement. Missing progress initializes once:
EARLIEST at D, LATEST at the initialization statement's committed producer end. Pending
publications are excluded without blocking them. Ownership changes never recalculate C.
Commits validate every requested end between durable C and committed producer end,
including unchanged idempotent requests; the durable starting C must remain replay-valid.
One bulk update changes only advanced rows. All included partitions succeed or fail
in one caller-owned transaction. [Reset](../consuming.md) alone may move C backward.

Caller-connection operations require short READ COMMITTED local JDBC transactions
and leave commit/rollback/close to the caller. Use one group per transaction and keep
heartbeat, reconciliation and progress operations separate. Authority/member-locking
operations set transaction-local `transaction_timeout` to the lease only when disabled.
An existing nonzero caller timeout is preserved, even if longer; repeated validation
does not restart it. PostgreSQL starts the timer when enabled, not retroactively.
Caller-held transactions can therefore delay reassignment; they cannot create
overlapping database ownership. Prepared/two-phase transactions are unsupported.

## Storage maintenance

Compaction frontiers, physical replay floors, deletion-history boundaries and durable
consumer progress are independent positions. [Storage protocols](storage.md) define
atomic base publication, bounded bootstrap protection, tombstone expiration and
recoverable physical reclamation. [Embedded maintenance](maintenance.md) schedules
those operations with database-leased topic authority and bounded work.
