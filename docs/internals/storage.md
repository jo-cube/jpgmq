# Storage

Flyway installs the topic catalog and partition heads in the `jpgmq` schema. Initialization refuses pre-18 servers and validates migration checksums.

Each topic owns a logged parent named by its numeric id and by default eight list
partitions allocated at creation. A head holds the next offset and segment
for one partition. The slot is the segment modulo the ring size. The topic stores its
ring size. The fixed fields of the log run from widest to narrowest
before the arrays to avoid padding between them. Index entries include optional
32-bit prints. The maximum number of records is 500, reduced on small pages to leave room for B-tree overhead.

Publishing groups records by partition, splitting at the page-dependent
record cap and the larger of 1 MiB and the topic message limit. The client
supplies each chunk's preceding record count and reserves the final count
per partition. A single partition uses two scalars and the UPDATE itself
takes the lock, even across several chunks. For multiple partitions the
statement pairs two integer arrays and locks matching heads in partition
order to prevent deadlock between opposite input orders.

Each head moves once. UPDATE RETURNING supplies the post-wait base and
segment. The insert reads the payload directly from VALUES once. For
multiple partitions DISTINCT ON exposes the uniqueness of the returned
heads so PostgreSQL can hash those narrow rows even for large batches.
There are two reservation parameters and seven per chunk, at most 57,346.
Reservation and insert share a statement and roll back together.
The final left join always evaluates the count check, even with no matching
heads. Direct DML, rules, row filters and triggers on library tables are
unsupported. Counting detects suppression but cannot detect substitution.

The sender keeps one growing batch per topic in opening order. A ready
batch joins a FIFO once and can still grow until taken. A replacement goes
to the end of the opening order. Before each dequeue the sender checks the
oldest linger deadline, even under sustained load. Once ready, a batch
cannot be overtaken by newly ready batches. Each topic's predecessor enters
the FIFO before its successor. One sender removes batches under the same
lock as admission and shutdown and executes them serially.

Flush queues every remaining batch and clears the growing set under that
lock. Waiting for the resulting FIFO tail (or the executing batch if the
queue is empty) covers exactly the admitted prefix, regardless of the order
batches opened. Each batch owns one result read by index. Observers receive
independent completions. Dispatch and deadline rejection synchronize on the
work item, so a rejected unsent batch cannot start later.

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
message and batch limits. The format requires fresh pre-release storage.

```json
[["type","application/json"],["a",""],["a",{"hex":"00ff"}],["a","{\"hex\":\"00ff\"}"]]
```

The [consumer protocol](consuming.md) describes assignments, leases and progress.

## Cleanup

A worker calls the volatile maintenance function in one auto-commit
statement per step. The candidate scan skips locked topic rows and cycles
through topic ids. The topic lock serializes the decision. All subordinate
queries see fresh snapshots. A late invocation carries only the last topic
id for fairness. It has no remembered table number or pre-authorized step.

The write segment has no segments entry. Opening inserts an entry for
the draining segment and increments the write number. It requires a free
slot, all heads current and data since a head entered the segment.
segment_start is captured on a move. Age is database wall time since
opening, compared with retention divided by the number of slots minus
two. No publisher updates the catalog. A mover locks at most 256 heads in ascending order,
skipping busy heads. The catalog cursor advances to the next partition
after that group. At exhaustion the cursor resets so skipped heads
are retried. A crashed worker commits the cursor and moves together. A separate non-skipping existence check must find
no head in the draining segment before recording closure. A late publisher
therefore finishes before closure or sees its head in the new segment.

For DELETE only the oldest closed segment can be reclaimed, once a full
retention has passed. Emptying locks its leaf exclusively with NOWAIT for the first
ten attempts, then uses a 50 ms lock timeout per acquisition. A queued
exclusive request can delay later readers. Truncation, removal of the
segment entry and advancing the oldest number commit together. The
increasing numbers distinguish physical reuse. A failed step rolls back
in a subtransaction under the topic lock. Busy resources retry after
100 ms. Other step errors back off from one to 256 seconds. Poll cadence
and available workers determine when the next attempt actually runs.

## Compacted logs

The worker uses the topic row to cycle through movement, folding, marker
expiry, age expiry and truncation. Each data phase has its own partition
cursor. An idle topic stores the active leaf and its insert counter sampled
before the work check. A change only prompts another look. The timed
fallback also covers statistics delayed by a session or reset by a crash.

The topic row is the sole cleanup gate across movement, folding, expiry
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
to disk at the maximum message setting. The hash index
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

## Cleanup scheduling and inspection

A pass takes a target in milliseconds. JDBC cancellation is independent of
this target. A completed fold returns the topic and the remaining offsets,
including arrivals since rotation. A failed step returns the database error
after rolling back its subtransaction. These are scheduling hints. The next
decision still locks the topic and checks the heads, segment and floors.

The cleanup view derives due work from the open and oldest segment clocks,
the outstanding moves, the first waiting prefix and the most recently
observed expiry deadline. A failed pass preserves the first failure time
until recovery. Last attempt records work on this topic. Idle checks never
write a heartbeat. A missing or stale attempt on overdue work is evidence
of absent progress, not proof that no process exists.

One registry lock protects pool identity, registration and retirement.
When the last client stops, wake the worker. It removes the identity
only after returning the loan. A new registration before removal keeps
the same thread. Otherwise the closer joins it. No database call holds
the lock. Registrations are weak, and the thread inherits no application
thread locals. Collection is a fallback for abandoned handles. Explicit
close is the only deterministic shutdown boundary.
