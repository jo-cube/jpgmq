# Consumer protocol

See [consumer states](consumer-states.md) for call admission, results and invalidation.

Here K is the saved next offset, C the next delivery and N the exclusive head.
For compacted partitions F is the fold boundary. F0 and B are the boundary
and head at the start of the rebuild.

Membership changes lock the group, then the members of the group
in UUID order, then changed assignments in (topic ID, partition) order. All reads after
the group lock use fresh READ COMMITTED snapshots. A first join inserts
all starts atomically with membership. A delayed join gets a fresh UUID
and can leave an unrenewed lease. It cannot reinitialize existing starts.
A leave removes its incarnation and recomputes the distribution. Every
rebalance also retires expired members and members of a previous server.
Heartbeat locks just the member and checks expiry **after** waiting.
Each scheduled renewal can try twice in sequence. An exception on the
first loan triggers one immediate retry. The usual delay after the pair
bounds the rate even when checkout fails immediately. An empty UPDATE
does not trigger a retry. The client deducts checkout time from the
remaining poll interval before binding the renewal. Network delays can still postpone the start of the
server statement. It cannot insert a missing member or shorten a newer renewal.

One member row stores the subscribed topic IDs. In increasing topic ID
order, divide a topic only among subscribers. Give each the integer
quotient. Award each remaining place to a different member in increasing
order of partitions assigned so far, preferring members already holding
more than the quotient, then UUID order. Retain each owner's partitions
up to its share and fill vacancies in UUID order. Identical subscriptions
differ by at most one per topic and overall.
An assignment held by an acknowledgement is skipped. A retry flag on
the remaining members requests a fresh pass. Without live members the
next join does it. There is deliberately no cascading foreign key to a
member. Every owner change increments the generation, including release
to nobody. A lease controls permission to read. Acknowledgement rights
end when the membership disappears, ownership changes or the server changes.

## Server changes

A member belongs to the PostgreSQL start time recorded by its join. A
promoted standby may have the same UUID, generation and K but different
messages at the same offsets. Reads (including the close check), renewals
and releases require a member of the running server. A read returns a row
even if the member is missing, so a lagging standby can be refused before
the client infers loss. A null retry flag on the primary means membership
ended. The next join removes the previous UUID and all members from other
server starts before sharing. A surviving consumer uses the retention floor
for missing starts because the standby may have missed the entire first join.

The statements before and after a block, position writes and lost-reply
recovery all check membership in the same SQL statement as the operation. The member
lookup takes no row lock and imposes no lease deadline on acknowledgement.
On another server recovery retains no assignments, so even an exact target
match cannot resolve a lost reply. The next poll reads the surviving K.

## Handover

For a living holder write only next_member_id. Sharing can withdraw or
replace that request. For a departed or expired holder change ownership
immediately. The next read excludes announced partitions from its byte
window. A commit returns all announcements for this member through a
partial index, even when it only updated a different partition. Discard
the relevant buffered suffixes and pending skips. Without a listener a withdrawn
announcement can resume at C until release starts. With a listener
latch the request until a generation change.

Only poll releases individual partitions. Group those with no
unacknowledged deliveries in one statement. Close leaves the whole group.
After maxPollInterval from first observation, release even with outstanding
records and invalidate all deliveries. Release takes the group lock then
ordered assignment locks, compares the holder and generation and installs
the current requested owner. K, F0, B and restart count stay unchanged.
If the request was withdrawn in flight, retain the holder and advance
the generation anyway. A lost reply leaves the same releases to retry
before the next fetch. This fence prevents late requests from taking
effect after a withdrawal or after ownership returns. A confirmed commit
remains confirmed if the following release fails.

A voluntary transfer can retire one cursor while tokens covering other
partitions remain valid. Bind each batch end to that cursor incarnation.
A repeated commit cannot advance a reacquired partition after a successor
has sought backwards.

## Reading

Sort topics by ID and divide them into fixed groups of at most four.
A single group reads in one round trip. For more groups poll all
heads when idle, then choose a group with outstanding data in rotation.
Every page includes all heads, so a backlog needs no preliminary check.
Carry the compacted floor and eligible target even for idle topics
outside the group so a busy group cannot hide a restart or acquisition.
Within a group, index generation and offset arrays by the topic's base
plus its partition. Never reuse a buffered position for a new generation.
One SQL byte window spans the group's time-based and compacted scans.

After cleanup truncates a segment, `ANALYZE` can record zero pages.
A cached plan may then scan the whole segment for every payload as it
refills. In the same pgJDBC execution, a preceding SELECT discourages
sequential and bitmap scans **before** the read is planned. Both settings
are transaction-local, including on the locked retry. Lateral lookups
keep the group and partition keys in the index conditions. A full join
avoids comparing each assignment with every row on the page.

Each ordinary read is one snapshot of membership, assignments and heads,
with no tuple locks. A rotated partition order gives the next partition
first choice after a delivery. The lateral scan only runs for partitions
with a head beyond the end of the local buffer. It starts at last_offset
at least that end. The SQL window charges preceding rows only, counting
the greater of encoded bytes and 64 bytes per record. The first row
always fits. Sort and size only row metadata. Once in delivery order,
look up each selected payload by partition, last offset and slot in the
same snapshot. The lateral limit keeps these lookups after the sort
and the slot identifies the leaf even after a ring wrap.

Estimate a physical row limit from the last page's average charge.
Cap it at 16,384 to leave 256 bytes per candidate for each 4 MiB sort,
including tuple and sort overhead even for single-message rows.
Start with a full row of tiny records, or single records for a budget
smaller than that. Estimates can shorten a page but never bypass its
byte window. Each poll rotates a partly consumed partition to the back.
An interrupted handoff or heartbeat forces a fresh assignment check
before using a suffix. The independent monotonic deadline also applies
when a heartbeat is delayed. A failed check cannot renew that deadline.

No candidate due to a limit is different from a candidate with no row.
Only the latter proves exhaustion up to the snapshot head. Clip just
the first covering row. Stop before every discontinuity, even in the
middle of a result.
A page is private to the worker until a successful handoff moves the
delivered cursor. Only an acknowledgement or seek moves the durable cursor.
Gap and head errors belong to that same handoff. A page discarded because
of a gap moves neither fetched nor any compacted skip for any partition.
Resetting the cursors also discards any staged error. Pausing clears only
the staged error for that partition without resolving the gap, so resuming
or transferring it reports the gap again until an explicit seek. After a
rollback, expiry must be checked from the saved position, including the
previously delivered prefix.

See [poll and acknowledge](../consuming.md#poll-and-acknowledge) for the
idle retry schedule. A continuous long poll at the default cap costs
about 120 reads and four heartbeats per minute. Short polls can cost more.

## Acknowledging

The consumer holds separate saved, delivered and fetched offsets. Each batch
captures the cumulative delivered frontier and a delivery run token. A seek,
rejection or forced loss retires that token. One auto-commit statement locks
the affected assignment rows in topic and partition order, validates member,
generation and last observed saved position on **all** locked versions,
then advances all or none. There is no subsequent member or group lock.

Commits and seeks use the same transaction-local planner settings as
poll. Bind the group ID directly on the UPDATE too. With stale statistics,
joining only through the locked rows can scan the entire assignment index.
For a block, change the settings after application SQL returns. The earlier
ownership check instead disables server preparation on that statement
when the wrapper exposes pgJDBC.

SQLSTATE 57014 from `execute()` of either the planner SELECT or the
auto-commit update proves rejection. Invalidate deliveries without trying
to lock the same rows for recovery. Failures after execution, even 57014
from `getMoreResults()`, decoding or release, still need recovery.
Cancellation of recovery itself leaves the original outcome unresolved.

After a lost reply, lock in the same order. An earlier writer must finish
first or fail its generation check later. For a commit at generation g,
map g and g+1 to g+1 and compare K with the target. A seek increments g
in its own UPDATE even when K stays put. Its recovery maps g to g+2
(rejected) and g+1 to g+3 (stored), leaving g+2 and g+3 unchanged.
Install the returned generation and K before the next read.

An announcement or withdrawal preserves g. This member resolves pending
writes before releasing, and a removed member rejoins with a new UUID.
Thus no handover can mimic a seek while its outcome is pending. One
retained row proves the entire atomic write. With none the outcome is
unknown. Recovery uses the same request timeout and never extends a lease.
Unresolved recovery blocks delivery.

## Effects

The worker starts the transaction. One unlocked validation checks ownership
and exact starts and obtains the PostgreSQL transaction id. A synchronous
handoff lends the connection to the application thread for the block.
During this interval the worker waits. JDBC wrappers prevent transaction
control and access through statement and result back references.

After handback the worker acquires the usual ordered assignment locks and
requires the original full transaction id as well. An ended transaction
cannot pass that test, even after another BEGIN. A swallowed statement
error leaves PostgreSQL unable to run the acknowledgement until rollback.
An application savepoint made after validation retains the transaction id.
The database rolls back the entire unit on rejection. Once COMMIT has been
attempted only the usual generation fence may decide a lost reply.

Take application locks first, optional publish heads next and assignment
locks last. Avoid reverse ordering across calls. A stalled application
can hold its own locks but does not pin an assignment during its block.
A timed-out close must be retried after the caller cooperates.

## Compact reads and restarts

On creation each assignment records the compacted boundary F0, the head B
and a position in one snapshot. EARLIEST uses the expired prefix D.
LATEST uses B. H is one beyond the last forgotten marker. From position C,
require D ≤ C and H ≤ max(C, F0). A marker already behind F0 at a fresh
start cannot have a surviving older value in that empty state. Resampling
on takeover could excuse a marker the previous owner still needed.

A single READ COMMITTED statement reads membership, assignments, floors,
heads, retained values below F and log rows from F. An index probe for the
last retained offset proves exhaustion independently of the byte window.
The log gets the remaining row limit. Its end sentinel must join the last
offset to the head. A gap discards the page and retries once after locking
the partitioned log in ACCESS SHARE mode in a preceding statement. This
prevents TRUNCATE from making the new snapshot inconsistent. A second gap
is an error. A buffered suffix keeps its original proof until delivered.

A batch carries start and end positions for changed partitions. Leading
holes belong to that batch and trailing holes advance only as the last
buffered record is handed off. Keep the end of the last real delivery
separate from C. A skip alone needs no acknowledgement. The next effects
batch starts at the larger of K and the last real delivery end. An
intervening commit of an empty interval can advance K within that gap.
The locked comparison still uses the exact observed K.

A restart block uses the effects transaction and final generation check.
The update samples D, F and N again and increments the restart count
for inspection in `consumer_lag`. Other seeks disable rebuild eligibility
even when the requested position is unchanged.

## Readiness

Only an eligible run with all deliveries saved and C ≥ max(B, F) qualifies. The buffered
end carries no acknowledgement. A later read can observe a larger F and
withdraw the claim. In particular a partial pass through latest can skip
the earlier value of a key whose replacement lies ahead. Crossing F
includes those replacements. Reaching B also covers the head sampled
when starting. Together with the marker and age checks this establishes
per-partition state at C, provided state and position move together.
Age expiry does not generate deletes.

The client checks local cursors and the last observed ownership. SQL sees
saved positions only. On a new assignment invalidate the old deliveries
and load the stored bounds and qualification along with K.

## Callback admission

A completed read hands the serial state to the poll caller. Lost owners
are removed before notification. An announcement freezes its deliveries
until revocation starts and release is safe, or its deadline runs out.
Record the start of assignment before entering user code. Only its success
permits delivery. Consume each end event before calling the listener.
Otherwise a listener committing invalidated work could block every poll. Process loss, revocation and
assignment in order, rechecking membership after each before delivery.
A change back to an earlier stage ends that poll without records.
Recovery installs its own generation before comparison with the next read.

User code runs with neither the lock, a worker task nor a loan. Only the
current callback thread can enter a nested operation. That operation
disables reentry, including during a JDBC effects block which has a worker
waiting for its loan. A concurrent close requests shutdown, signals the
poll and waits outside the lock. Its serial ownership check queues behind
any abandoned read and never joins as a new member. On timeout, shutdown
disables renewal, including a heartbeat still waiting for checkout.
The last active caller queues leave behind outstanding work. An already
dispatched heartbeat cannot recreate a deleted member.

## Boundary writes

`beginningOffsets` probes the head and floor by partition with lateral
limits. Both this query and the restart UPDATE can read the first log row
in each refilled segment. Discouraging sequential and bitmap scans before
planning keeps that search indexed. `endOffsets` only reads heads and
retains its ordinary plan.

A collection seek uses one ordered lock set and one validity test for all
rows. The UPDATE samples each head or first retained log offset, and D,
F and N for a compacted restart. RETURNING identifies each target by topic
and partition. If the reply is lost, the generation proves the outcome
without resampling a possibly newer boundary.

## Pause and position

At handoff publish C, K and N minus C alongside the immutable assignment
in `ConsumerView`. Only handoffs (delivery, write completion, callback entry,
failed fetch) and local pause changes update this picture. A negative input offset
suppresses candidates for a paused or revoking owner while retaining the
membership row, head and announcement. Pause moves the suffix to a separate
budget. Charge at least 64 bytes per record, key and value lengths, and
a conservative allowance for escaped headers. Keep the longest prefix
that fits. For a partial suffix rewind the fetched boundary to one past
the last kept offset. For an empty one rewind to C. Release, reset and seek discard affected pages.

A retained page proves the interval through its fetched boundary, including
any observed markers, and pausing keeps any already-allowed compacted skip
until resume while never advancing across an unresolved gap. Pausing neither
changes this proof nor extends it.
A forgotten marker beyond that interval implies a larger F. It cannot
certify readiness there, and the next fetch checks D and H before crossing
the boundary. During an abandoned read coalesce pause changes against the
published assignment and apply only to identical cursors at handoff. A
replacement owner of the same partition must start unpaused.
