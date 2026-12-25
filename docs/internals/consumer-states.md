# Consumer states

Read the three parts of this table together. A handle admits a call, the
poll determines what is visible, and each partition determines what can
move. Use Closing/Closed before Busy and Busy before Open/New. Poll rows
describe stages and obligations that can overlap. For example, an abandoned
read can be resolving a write. The [protocol](consuming.md) explains the SQL and lock ordering.

| Scope and state | Evidence today | Entry and exit |
|---|---|---|
| Handle · New | No `subscription` | Construct → subscribe once or close. |
| Handle · Open | Subscription, no `busy` caller | Enter a serial call → Busy. The worker can still have a read. |
| Handle · Busy | `busy` owns admission | Return or throw → New/Open unless closing. A listener lends its thread one nested call at a time via `callback`. |
| Handle · Closing | `closing`, possibly still busy | Close signals poll and waits for user code. Check ownership for listeners. Even on timeout set `stopping` and `leaveWhenIdle`. Last caller queues one `leaving` future. |
| Handle · Closed | Leave finished, executors and cleanup stopped | Terminal, including failed leave. Further close waits on the same result. |
| Poll · Idle | No read, check, handoff or recovery due | First read joins (`member` null, `previous` identifies a retired join). A checked buffer can deliver locally. |
| Poll · Reading | `reading` future, even if done | Submit fetch. Timeout, wake or interrupt can leave it here. Next poll awaits it, including any error, then checks ownership again before delivery. |
| Poll · Checking | `staged`, `recheck`, old check, notice or transfer due | Revalidate before draining. Retry `releasing` generations before reading. Notify lost → revoked → assigned, refetch after each. A repeated or earlier stage ends this poll empty. |
| Poll · Handoff | Caller owns completed read | Throw `readFailure` or hand out skips and records, then publish a snapshot. A quiet timed poll may wait and loop. |
| Poll · Unresolved | `pending` change after failed recovery | Poll fences it before reading. Retry failure stays here. Success resets to recovered positions. Listener close also tries recovery. |
| Partition · Absent | No local cursor | Join or acquisition loads assignment generation, saved offset K and rebuild bounds. Database ownership can already differ from this picture. |
| Partition · Active | Cursor in `positions`, neither paused nor giving up | Fetch ahead, deliver at C, acknowledge to K. Loss resets the run and removes lost cursors. |
| Partition · Paused | In `pauses`, possibly a held suffix | Pause/resume locally. Defer during Reading, apply only to the same owner. Still checks membership. |
| Partition · Giving up | `next_member_id` observed, `deadlines` entry | Drop suffix and freeze. Can also be paused. Withdrawal can resume without a listener. Poll releases after revoke (if applicable) and settlement, or forces reset for unsaved work at deadline. Absent locally even if release needs retry. |

## Apply admission first

Ordinary calls return Unit unless a result is listed. Rejection here is
local, preserves batches and throws IllegalStateException.

* New permits subscribe, offset queries, wakeup and close. Open permits all
  except resubscription. Empty lists and repeated topic IDs throw
  IllegalArgumentException before the subscription check. Subscribe
  schedules renewal and optionally cleanup. It does not join.
* Busy, Closing and Closed refuse ordinary calls. Only the listener thread
  can inspect, query, pause/resume, commit or seek, even during close.
  An effects block cannot nest these. A caller cannot close inside its own call.
* Wakeup always sets one local flag, even after close. Checkpoints test
  closing, thread interrupt (cleared), then wake (consumed), in that order.
  A late signal can miss this delivery. Only poll consumes wake. Wakeup itself never runs SQL.
* Either close stops admission permanently. It never auto-commits. The
  listener ownership check queues behind reads, reports loss on failure,
  then revokes remaining known owners. Leave uses SQL if joined. Timeout
  or interruption can skip callbacks, never preempts one already running,
  and calls for another close. A close can throw callback, check or leave
  errors, TimeoutException or InterruptedException. A failed leave relies
  on lease expiry. Negative poll or close
  waits throw IllegalArgumentException and overflowing nanoseconds throw
  ArithmeticException.

## Then apply the call

Unless specified, batches survive. Database calls can throw SQLException.
During Reading, queries and writes queue behind the worker. Writes publish
a snapshot even on failure. Local calls see the last published picture.

| Call | Result, database access and effect on batches |
|---|---|
| assignment, paused | Local sets, empty before join. |
| position, committed, currentLag | Local C, K, observed head minus C. Absent throws IllegalArgumentException. |
| isCaughtUp(p), isCaughtUp() | Local. Requires a compacted subscription or throws IllegalStateException. False for absent or DELETE. Aggregate needs at least one compacted owner and all such owners ready. See below. |
| pause, resume | Local, idempotent. Any absent selection rejects the whole call with IllegalArgumentException. Pause can clear a staged expiry for that partition. |
| beginningOffsets, endOffsets, offsetsForTimes | Empty map locally or one query even for unassigned partitions. Return floors, exclusive heads or first time matches (nullable). No refresh. |
| poll | Zero waits for one attempt. Positive may return before completion. Drain a recently verified suffix locally or use SQL. Return a batch or throw InterruptedException, WakeupException, callback or read error. Repeated membership churn can throw IllegalStateException. See below. |
| commit() | All C above K. Reject if the run is unsafe. |
| commit(batch) | No ends means unconditional local success. Otherwise require a current run. Save cumulative ends still ahead of K on the same cursor, ignoring released cursors. |
| commit(batch, block) | Current run and progress required. For each record-bearing partition (or skips in a wholly empty advancing batch) require the same owner and start ≤ K < end. SQL transaction only for these partitions. Reject duplicates and out-of-order work. |
| seek, seekToBeginning, seekToEnd | Unresolved rejects with IllegalStateException. Empty selection, absent partition or negative offset throws IllegalArgumentException. Otherwise SQL saves the literal, floor or head immediately, once per distinct selection. Beginning also accepts a transaction block. All retire every batch and replay unsaved deliveries elsewhere. Only beginning restores rebuild eligibility. |

### What survives

* A completed delivery includes **all** outstanding ends even if empty. A
  timeout while waiting for SQL or a callback order stop returns no ends.
  Empty skips alone need no acknowledgement. Without moves, plain commits
  use no SQL. Otherwise writes check member, generation and K atomically.
* Rejection (even local token rejection), transaction rollback, forced
  release of unsaved work, loss and DataLossException reset all deliveries
  to K, drop pages and staged errors and retire tokens. A block error
  escapes unchanged.
  CommitException reports NOT_COMMITTED or UNKNOWN. A lost reply triggers
  SQL recovery. Proof of success can preserve the run, partial ownership
  resets it. UNKNOWN need not mean a fence is still pending. With a
  pending fence, seek is blocked and old tokens stay retired. A bare
  commit still follows the unsafe check and cannot advance K.
* Discarding unsaved records makes bare commit unsafe (`epoch == null`).
  Delivery restores it, even empty. With a listener a non-continuation
  fetch or close check can restore it earlier if no loss notice waits.
  Old tokens never revive. A plain commit cannot save a private page.
* Read transport failure alone preserves deliveries. ExpiredMessagesException
  preserves earlier tokens and can repeat until reset, pause or transfer.
  A head violation resets and is consumed on throw. A failed assignment
  callback retries. Loss and revocation are consumed before entry.
* Ready requires an observed eligible target, C through that target and
  the observed fold, and K through the last real delivery. Pending recovery
  or a staged read error suppresses all readiness. Reset clears observed
  targets. A new read can restore or withdraw readiness.
* Reads check membership, writes check the affected owners. A buffered suffix can
  miss takeover until a heartbeat or the independent check deadline.
  Lease expiry stops a database read, but the old owner can still write
  until removal or a server change. Any changed generation or K at read
  invalidates the run. A recovered fence installs its own generation first.

### Combinations ruled out

One lock admits one outer caller. Nested admission clears the callback slot
until return. Leave queues once after busy clears, and submit refuses work
after that. The serial read completes before delivery. Reset clears both
active and held pages. At a settled handoff K ≤ C ≤ fetched (C may exceed
head after a seek). A skipped interval can put K ahead of the last real
record. Release removes the cursor before sending SQL. Losing an unseen
assignment cannot emit loss because only assignment entry records it as
known. Do not infer ownership from the snapshot, absence of a worker from
an idle caller, or success of a poll from a non-null epoch.
