# Consumer protocol

Membership changes lock the group, then the members of this subscription
in UUID order, then changed assignments in partition order. All reads after
the group lock use fresh READ COMMITTED snapshots. A first join inserts
all starts atomically with membership. A delayed join gets a fresh UUID
and can leave an unrenewed lease. It cannot reinitialize existing starts.
A leave removes just that incarnation and recomputes the distribution.
Heartbeat locks just the member and checks expiry **after** waiting.
The client deducts checkout time from the remaining poll interval before
binding the renewal. Network delays can still postpone the start of the
server statement. It cannot insert a missing member or shorten a newer renewal.

Sticky assignment retains existing owners up to their balanced shares.
An assignment held by an acknowledgement is skipped. A retry flag on
the remaining members requests a fresh pass. Without live members the
next join does it. There is deliberately no cascading foreign key to a
member. Every owner change increments the generation, including release
to nobody. A lease controls permission to read. Acknowledgement rights
end when ownership changes.

## Reading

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
Gap and head errors belong to that same handoff. Resetting the cursors
also discards any staged error. After a rollback, expiry must be checked
from the saved position, including the previously delivered prefix.

The idle retry delay doubles from 10 ms. Each pause is capped by
fetchMaxWait (500 ms by default), one third of maxPollInterval and
the time left. A continuous long poll at the cap costs about 120 reads and four heartbeat statements
per minute at defaults. Short explicit polls can cost more.

## Acknowledging

The consumer holds separate saved, delivered and fetched offsets. Batch
tokens capture the cumulative delivered frontier and an epoch. A seek,
rejection or revocation discards the epoch. One auto-commit statement locks
the affected assignment rows in partition order, validates member,
generation and last observed saved position on **all** locked versions,
then advances all or none. There is no subsequent member or group lock.

SQLSTATE 57014 from execution of the auto-commit update proves rejection.
Invalidate deliveries without trying to lock the same rows for recovery.
Errors after execution, including during release, still need recovery.
Cancellation of recovery itself leaves the original outcome unresolved.

A locked reread of an unchanged position does not exclude a delayed write.
On lost reply, lock in the same order and set generation g+1 for this
member at g or g+1. Holding a row makes recovery wait for an earlier writer.
Getting there first fences the delayed writer. A repeated recovery cannot
increment again or undo a newer write. Going away and returning needs at
least two owner changes. Thus one retained assignment proves the outcome
of an atomic move, whereas no retained row proves nothing. Seeking to the
already saved position is idempotent. An unresolved fence blocks further
delivery. Recovery uses the same request timeout as the original write. It never extends a lease.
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
