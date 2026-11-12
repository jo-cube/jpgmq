# Storage and transaction architecture

The [initial schema](../src/main/resources/jpgmq/db/migration/V1__initial_schema.sql), with
the [bounded job-check update](../src/main/resources/jpgmq/db/migration/V2__bounded_compaction_batches.sql),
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
`FOR NO KEY UPDATE` in `(topic_id,partition_id)` order. Internal allocation and record
insertion share that transaction. Multi-row inserts contain at most 1,024 rows;
multiple chunks still commit atomically. Counter locks last through commit, preventing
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
for its publishers, locks every head in partition order, records committed ends,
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

A poll rotates its first partition for fairness and stages cursor changes until the
whole call succeeds. Each partition statement has its own READ COMMITTED snapshot;
a poll is not a cross-partition atomic image. No transaction survives application
processing or an idle wait. F, D, H, durable C and bootstrap B have distinct meanings;
see [compaction](compaction.md), [bootstrap](bootstrap.md) and [deletion validity](tombstone-expiration.md).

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
in one caller-owned transaction. [Reset](consumers.md) alone may move C backward.

Caller-connection operations require short READ COMMITTED local JDBC transactions
and leave commit/rollback/close to the caller. Use one group per transaction and keep
heartbeat, reconciliation and progress operations separate. Authority/member-locking
operations set transaction-local `transaction_timeout` to the lease only when disabled.
An existing nonzero caller timeout is preserved, even if longer; repeated validation
does not restart it. PostgreSQL starts the timer when enabled, not retroactively.
Caller-held transactions can therefore delay reassignment; they cannot create
overlapping database ownership. Prepared/two-phase transactions are unsupported.

## Retention and physical recovery

Non-compacted windows become eligible only after a complete retention period since
sealing, conservatively preserving the minimum append lifetime. Unlimited retention
keeps history. Active/prepared/young windows remain intact, and maintenance processes
the oldest outstanding window first without waiting for lagging groups.

A transaction locks candidate metadata and every replay-floor row in partition order,
publishes D from sealed ends, and marks `sealed -> reclaiming`. D never moves backward;
empty ranges need no write. This invalidation commits **before** physical detach.
Reads and progress commits pin D/H with shared locks, so floor publication cannot
race a validated operation. After invalidation, stale batches cannot bridge the gap.

Cleanup pins the window row, inspects `pg_inherits`, and runs `DETACH PARTITION
CONCURRENTLY` on a separate auto-commit connection. Interrupted detach leaves
`inhdetachpending`; recovery uses `FINALIZE` on the guard connection itself to avoid
self-blocking on its older snapshot. A detached or already missing child is recoverable.
DROP and `reclaimed` metadata commit together. Failures can be ambiguous; reinvocation
inspects durable state. Required completed identities/sealing ends remain for recovery and boundary
calculation; [bounded pruning](maintenance.md#metadata-lifecycle) removes obsolete ones.

Compacted reclamation uses the same physical protocol but requires complete published
F coverage and no unfinished source job. It changes neither D nor C. Physical removal
needs no row-by-row log deletion or log vacuum; base churn uses ordinary autovacuum.
Old transactions can delay DDL across topics; caller/maintenance timeouts bound attempts,
not all eventual maintenance latency. See [maintenance lifecycle](maintenance.md).

PostgreSQL contracts: [partitioning](https://www.postgresql.org/docs/18/ddl-partitioning.html),
[row locks](https://www.postgresql.org/docs/18/explicit-locking.html),
[statement snapshots](https://www.postgresql.org/docs/18/transaction-iso.html),
[detach/FINALIZE](https://www.postgresql.org/docs/18/sql-altertable.html), and
[transaction timeouts](https://www.postgresql.org/docs/18/runtime-config-client.html#GUC-TRANSACTION-TIMEOUT).
