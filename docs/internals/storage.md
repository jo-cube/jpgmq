# Storage

Flyway installs the topic catalog and partition heads in the `jpgmq` schema. Initialization refuses pre-18 servers and validates migration checksums.

Each topic owns a logged parent named by its numeric id and by default eight list
partitions allocated at creation. A head holds the next offset and segment
for one partition. The slot is the segment modulo the ring size. The topic stores its
ring size. The fixed fields of the log run from widest to narrowest
before the arrays to avoid padding between them. Index entries include optional
32-bit prints. The maximum number of records is 500, reduced on small pages to leave room for B-tree overhead.

Publishing groups records by partition, splitting at the page-dependent
record cap and the larger of 1 MiB and the topic message limit. Each log
table checks a fixed 4 MiB ceiling so raising the client limit needs no DDL.
The client supplies each chunk’s preceding record count and reserves the
final count per partition. A single partition uses two scalars and the
UPDATE itself takes the lock, even across several chunks. For multiple
partitions the statement pairs two integer arrays and locks matching
heads in partition order to prevent deadlock between opposite input orders.

Each head moves once. UPDATE RETURNING supplies the post-wait base and
segment. The insert reads the payload directly from VALUES once. For
multiple partitions DISTINCT ON exposes the uniqueness of the returned
heads so PostgreSQL can hash those narrow rows even for large batches.
There are two reservation parameters and seven per chunk, at most 57,346.
Reservation and insert share a statement and roll back together.
The final left join always evaluates the count check, even with no matching
heads. Direct DML, rules, row filters and triggers on library tables are
unsupported. Counting detects suppression but cannot detect substitution.

## Sharing a statement

The publisher copies inputs, validates topic, routes, lengths and headers,
then injects trace headers within the remaining byte budget. Keys and values
travel as binary arrays. Header names must be valid Unicode. Binary values
and NUL are encoded before binding the text array. Topic creation and opening
also return whether the server uses UTF8. On other encodings a non-ASCII
header could still fail conversion, so that `publish` call executes alone.

Each immediate call hashes keys once and picks one rotating partition for
its unrouted null keys. Multi-partition lists and calls too large to fit
twice run independently. There is no reservation across heads.

1. **Waiting.** Under the publisher lock, join a partition's open batch
   if all 8,192-record and 16 MiB limits still hold. Otherwise start a new
   batch. Its worker waits at most one request timeout for a place, without
   a loan. Only the newest batch grows, through checkout.
2. **Running.** Reserve up to `maxInFlightPerPartition` places on each
   partition. Queue excess batches in admission order before starting
   their workers. Only the oldest waiter can claim the next place, even
   if newer workers run first. Seal under the lock after checkout and
   before building the append.
3. **Done.** Each receipt returns its own consecutive slice or a distinct
   exception with the same cause, even after interruption. Track the worker
   through release. Wake the next waiter when a place is available.

Other publishers, caller-owned transactions and sends coordinate through
PostgreSQL locks.

For `send` there is one growing batch per topic. A replacement starts a new linger
interval. Reaching a byte target queues a batch once. It can keep growing
until taken or sealed. A sender checks the oldest linger deadline before
each dequeue, even under load. The queue can skip topics already executing.
A byte target alone dispatches only when no other send is in flight.
Linger, hard limits, pressure and flush remove this restriction. A topic's
predecessor is ready before its successor and only one can execute at once.

Admission, dequeue and shutdown share a lock. Flush seals every open send batch
and snapshots **all** queued and executing send results under that lock. A single
tail result would miss out-of-order completion across topics. Wait outside
the lock. Each receipt indexes its batch result. A worker covers context
attachment, execution and loan release with the same failure handler.
Completing before release lets callers proceed during recycling. Dispatch
and close-time rejection synchronize on the work item, so a rejected unsent
batch cannot start later. An interrupted sender rechecks the queue.

## Keys and headers

The covering index contains CRC32C of each key as a signed int4 with
unchanged bits. Null keys use zero and cannot match a byte key. The lookup
joins candidates back by partition, last offset and slot, then checks exact
key bytes to eliminate collisions. Absent headers use a SQL null for the
whole row. Otherwise the array holds one optional JSON text per record.

Each JSON document is an ordered array of two-element arrays. The first
element is the header name as a JSON string. Names may repeat and escaped
NUL is preserved in `json`. The second element is either a JSON string for
strict UTF-8 without NUL (including the empty string), or an object whose
sole field `hex` holds two lowercase hexadecimal digits per original byte.
Decode strings by JSON unescaping followed by UTF-8 encoding, without
normalization. Decode objects by hex decoding. The JSON type distinguishes
even text that looks exactly like a binary object. Ordinary text costs its
UTF-8 length plus framing and JSON escapes. The encoded size counts toward
message and batch limits.

```json
[["type","application/json"],["a",""],["a",{"hex":"00ff"}],["a","{\"hex\":\"00ff\"}"]]
```

The [consumer protocol](consuming.md) describes assignments, leases and progress.

## Cleanup

A worker calls the maintenance procedure in one auto-commit
statement per step. The candidate scan skips locked topic rows and cycles
through topic ids. The topic lock serializes the decision. All subordinate
queries see fresh snapshots. A worker remembers the last topic id
for fairness. It carries
no table number or pre-authorized step.

The write segment has no segments entry. Opening inserts an entry for
the draining segment and increments the write number. It requires a free
slot, all heads current and data since a head entered the segment.
segment_start is captured on a move. Age is database wall time since
opening, compared with retention divided by the number of slots minus
two. No publisher updates the catalog. A mover locks at most 256 heads in ascending order,
skipping busy heads. The catalog cursor advances to the next partition
after that group. At exhaustion the cursor resets so skipped heads
are retried. The cursor and moves commit or roll back together. A separate non-skipping existence check must find
no head in the draining segment before recording closure. A late publisher
therefore finishes before closure or sees its head in the new segment.
Closure also records where the segment ended in every partition, in `ends`.
Heads move only once per segment, so segment_start still holds that offset.

For DELETE only the oldest closed segment can be reclaimed, once a full
retention has passed. Emptying locks its leaf exclusively with NOWAIT for the first
ten attempts, then uses a 50 ms lock timeout per acquisition. A queued
exclusive request can delay later readers. Truncation, removal of the
previous empty entry and advancing the oldest number commit together. The
increasing numbers distinguish physical reuse. The entry of the
last emptied segment stays until the next one is emptied. Its `ends` are the
first retained offsets, which the partitions view shows without reading a log. A failed step rolls back
in a subtransaction under the topic lock. Busy resources retry after
100 ms. Other step errors back off from one to 256 seconds. Poll cadence
and available workers determine when the next attempt actually runs.

## Compacted logs

The worker uses the topic row to cycle through movement, folding, marker
expiry, age expiry and truncation. Each data phase has its own partition
cursor. A failed fold sets the retry time on its floor. If the row is
locked, the handler skips it and saves the retry on the locked topic
instead. The same nullable array on the topic tracks failed expiry work
by phase and partition. A failure before the scan chooses a partition
delays that scan. The earliest outstanding retry can wake the topic.
`expiry_due` records ordinary expiry deadlines.

A successful fold retires its own error. An expiry scan can also find
that a replacement or a change of settings removed the need for a retry.
Only a complete scan can clear a due error without selecting that partition.
Switching to COMPACT retires age expiry. The worker combines outstanding
messages only on failure or during recovery. Cancelling the handler or
losing its session rolls back the pass, including any retry updates.

An idle topic stores the active leaf and its insert counter sampled
before the work check. A change only prompts another look. The timed
fallback also covers statistics delayed by a session or reset by a crash.

The topic row serializes movement, folding, expiry
and truncation. Each phase runs with fresh snapshots after acquiring it.
F (compacted_to) is the first unprocessed offset. A pass cannot reach past
the start of the current segment. During movement it also stops before
the first row of a draining segment, even for a head that has moved.
The cursor checks continuity, row budgets and age in offset order. A
future timestamp blocks the rest of that partition. Closed rows cannot
change under the gate.

Grouping by the full key yields one winning offset per key. The gaps
between sorted winners encode a byte mask relative to F. A second scan
streams arrays through the mask directly into the upsert. Aligned
set-returning functions in the projection let PostgreSQL stream each
record. Putting those functions in FROM can spool a single expanded row
to disk at the maximum message setting. The indexed key
identity is the first 16 bytes of SHA-256. Conflict updates require exact
key equality. A suppressed update or a second hit on the same target
aborts the entire pass. RETURNING old.record_offset counts newly inserted
keys, including delete markers. The count and F commit with those writes.
The oldest closed leaf is reusable only when every partition's last
offset there is below its own F.

H (forgotten_to) advances past a contiguous prefix of retained markers
in offset order. The partial index omits live values. A commit can take
longer than a client deadline. For positive deleteRetention a later
transaction observes the committed prefix through F, recording the time
and exclusive end of that cohort. Incoming markers cannot reset its clock
or expire with it. D (expired_to) advances through a prefix of all latest
rows by append age for COMPACT_DELETE. Neither pass skips a young entry.
Both delete by partition, identity and exact offset and check the number
removed before advancing the corresponding floor and reducing the count.

## Lookups

TRUNCATE is not transactional for readers with an older snapshot. They find
the emptied table empty. A lookup in a compacted topic looks in two places, in
latest below F and in the log from F on. With a snapshot from before a fold it
has the old F and no folded message in latest, and once the table is emptied
no message in the log either. It would report a stored message as absent.

PostgreSQL locks all tables that a statement names before it takes the
snapshot of a READ COMMITTED statement. Emptying needs an exclusive lock on
the table. So a single statement that reads floors, latest and the log is
safe. Either it holds its locks before the table is emptied, and the table
stays. Or it waits, and its snapshot then shows the fold, which committed
earlier. In a function this holds only if the function is VOLATILE. A STABLE
one reuses the snapshot of its caller. Reading the floors in a statement
before breaks it as well. Under REPEATABLE READ no function can take a new
snapshot, so find_topic refuses compacted topics there. A DELETE topic has one
place only. An emptied table there held expired messages.

messages_since needs two statements, the search and the reading. The locks of
the first last until the end of the transaction, so no table is emptied between
them. A fold in between is seen by the second as a whole.

read_messages finds the wanted range through the primary key. Offsets have no
gaps from F on and a row holds at most 500 messages, so a range of offsets
bounds the rows. It cuts the range on the narrow columns and unpacks only the
rows it returns.

For each topic, offsetsForTimes passes the expected id to find_topic. It
checks the id on the same row that search_times uses to choose the tables.
A separate check could race with deletion and recreation under the same
name. The SQL offsets_for_times takes a name alone and uses the same search.

search_times halves the offsets of all partitions in one recursive
statement. A row takes its time while its transaction holds the head, so times
rise with the offsets as long as the clock does. The search keeps two facts.
The message before low is older than the wanted time, or low is the first
retained offset. The message at high is at or after it, or high is the head.
Every round moves one bound to the middle or beyond, also in a gap of latest,
so it ends after about log2 of the offsets, whatever the times are. What it
finds is therefore a place where the time passes from older to not older. If
the clock went back there are several. A message at or after T that lies
before such a place has a later message older than T in front of the place, so
the clock went back between them by more than its distance from T. Search earlier by a bound on the total backward movement
over the search window to cover multiple clock corrections.

## Cleanup scheduling and inspection

Each checkout issues one maintenance statement. Both procedures run as
the schema owner with `pg_catalog, pg_temp` as their search path. PUBLIC
has no EXECUTE on either. Topic creation checks ownership in the insert
statement. For each due candidate the cleaner checks that its log,
slots and latest table belong to the same owner before touching them.
An empty due list needs no ownership checks. A missing relation reaches
the ordinary error path. A caller without EXECUTE waits four to six
minutes between attempts.

An automatic worker checks the database deadline, takes a topic with
SKIP LOCKED, then rechecks the deadline while taking the singleton
`cleanup_clock` row with SKIP LOCKED. Only the winner can start a step.
The two locks, work, topic feedback and next eligible time share a
transaction. Session death rolls them back together. A lost reply after
commit leaves the rest in force. Maintenance takes only the topic gate
for work. It can refresh a stale heartbeat after the step without waiting
on the clock. Neither path locks the clock on a fresh idle scan because
row locks can themselves generate WAL.

A pass takes a target in milliseconds. JDBC cancellation is independent of
this target. Start both fold and expiry at 1,000, one tenth the size-based
rotation threshold. A cold pass has no rate estimate and can still take
a whole row. Grow by at most a factor of two. After a successful fold,
compare outstanding offsets including the open segment with the previous
sample for that topic. On growth shorten its rest down to a quarter of
a pass. Keep that factor through shrinking samples until the remaining
count fits the next full offset budget. A fold stops at the end of one
partition, so its actual count can be arbitrarily small. This is an
estimate, subject to row sizes and the byte budget. Use the minimum
factor for awake compacting topics without a lock retry or error that
folded in the last 20 seconds (ten times the automatic cancellation
threshold). Only a successful fold renews that window. A revoked grant
or indefinitely held topic row cannot keep the whole database busy.

The worker returns the loan before sleeping. Cap rest at 20 seconds
and ignore a shared deadline beyond that horizon at both checks.
Each automatic pass
increments the clock's pass number. Only the worker holding the current
number follows a remaining rest or the earliest finite topic retry.
The number distinguishes successive winners even on the same topic.
An idle hint never extends shared rest. Each check still passes the gate.
Checkout, transit, commit and scheduling can extend the gap.

For monitoring, record the first reservation time in the existing head
update, rolling it back with the append. Clear it on movement. The earliest
such time bounds the rotation alert without reading a leaf or changing
the actual opening or retention schedule. This time can precede commit
in a long transaction. The view also uses the oldest segment, moves, the
first waiting prefix and observed expiry deadline. The shared clock records
worker activity independently of topic attempts. Its one-minute idle
refresh also elects one reporter every five minutes. Commit that claim
with the work, then read diagnostics on a separate auto-commit loan.
Use CALL with procedure-local JIT disabled for both requests. A SELECT
could compile even the outer function scan. The view reads the singleton
as a scalar so its default row estimate cannot multiply the plan cost.
Cancellation, session loss or a failed report can lose an interval's log lines,
so the view remains the independent source of alerts.

One registry lock protects pool identity, registration and retirement.
Both edges of checkout run under this lock, with the actual pool call
outside it. The last departure wakes a sleeping worker or interrupts one
waiting for a loan. A late loan is returned without starting work. Once
checkout wins the race, let the pass finish and return the loan. Remove
the identity only then. A new registration before removal keeps the same
thread. Otherwise the closer joins it. Registrations are weak, and the
thread inherits no application thread locals. Collection is a fallback
for abandoned handles. Explicit close is the deterministic shutdown boundary.

## Topic deletion

At READ COMMITTED, lock the topic first so maintenance finishes or skips
it. Check for live readers before queuing DDL. Drop the view before the
log, as a view reader opens them. Publishers waiting for a head already
hold the log, so drain it before touching heads. A compacted poll can
open latest first. If latest is busy after the log lock, fail immediately
with 55P03 and roll back so that reader can proceed.

A join can choose LATEST without scanning a log. In the same round trip as
the member insert it takes ACCESS SHARE on ONLY each subscribed log parent.
This needs SELECT, skips the leaves and holds off DROP until commit. Never
pin a head with KEY SHARE. A list publisher can queue on an old row version,
lock the newer version and need the old one again for UPDATE while another
publisher holds its queue position. A surviving KEY SHARE can close that cycle.

If DROP wins, the named log is gone and the join rolls back any new positions.
Otherwise DROP waits for the join. Check leases again in a fresh snapshot, locking members
in rebalance order to include any concurrent renewal. Remove expired
incarnations, preserving positions on every other topic.

Group deletion takes the same group lock as joining and rebalancing,
then checks each locked member even for a single-topic reset. A join
that loses the group between insertion and locking must retry. Deleting
the whole group retires its id. A fresh consumer uses its configured start
for missing positions. A returning incarnation still takes the conservative
replay path used after failover.
