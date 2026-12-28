# Consumer states

A consumer tracks `Consumer.Admission` (handle phase and caller slot under `lock`), `MembershipState` (group incarnation), `DeliveryRun` (batch token identity and bare-commit permission), `PollState` (buffered page status, read error, unresolved write, and pending releases), `ConsumerView` (caller-visible snapshot), and optional `Notifications` (listener state). Partition cursors live in `Consumption.positions` alongside `Pauses` and `deadlines`; each `Cursor` tracks four offsets: durable saved offset `K` (`saved`), delivered offset `C` (`delivered`), highest delivered record end (`lastRecordEnd`), and fetched offset (`fetched`).

Check admission first, then poll obligations, then per-partition state. Poll obligations can overlap: for example, an abandoned fetch can finish while a write recovery is pending. The [protocol](consuming.md) covers SQL and lock ordering.

| Scope and state | Type and value | Entry and exit |
|---|---|---|
| Handle · New | `Admission.Phase.NEW` | Constructed without a subscription. Subscribe once to enter `OPEN`, or close. |
| Handle · Open | `Admission.Phase.OPEN`, `owner == null` | Admits one outer caller (`owner = current`). An earlier worker read can still be running in `Consumer.reading`. |
| Handle · Busy | `Admission.owner != null` | Outer caller owns admission until return or throw. During a rebalance callback (`Callback.LISTENER`), the same thread may nest one non-polling call (`Callback.NESTED`). |
| Handle · Closing | `Admission.Phase.CLOSING`, then `STOPPING` | Close stops new calls, signals `poll`, waits for `owner == null`, and runs listener close checks and callbacks while heartbeats still run. Once callbacks finish, or close times out or is interrupted, `stopping = true` stops renewal and `Phase.STOPPING` queues leave as soon as `owner == null`. |
| Handle · Leaving | `Admission.Phase.LEAVING` | `startLeave()` queues one `leaving` future and shuts down the worker. Terminal even if leave fails; repeated `close` waits on the same future. |
| Membership · Never joined | `MembershipState.NeverJoined` | First `fetch` joins with `previous = null` and moves to `Joined`. |
| Membership · Joined | `MembershipState.Joined(member)` | Active incarnation read by heartbeats, reads, writes, and releases. Expiry, server change, or `leave` retires it to `Left(member)`. |
| Membership · Left | `MembershipState.Left(previous)` | Retired incarnation retained so a rejoin deletes the old member row and never samples `LATEST` twice. |
| Poll · Idle | `PollState.page == PageStatus.NONE` | No buffered records; the next poll fetches from the database. |
| Poll · Local drain | `PollState.page == PageStatus.CHECKED`, `!recheck`, `releasing.isEmpty()` | Buffered records were verified and can drain locally until `heartbeatInterval` elapses, a notice is waiting, or a deadline/settled handover is ready to release. |
| Poll · Reading | `Consumer.reading != null` | A worker `fetch` is running or completed unread. Timeout, wake, or interrupt leaves `reading` set; the next poll awaits it, applies deferred pauses, and checks ownership before delivery. |
| Poll · Checking | `PageStatus.UNCHECKED`, `recheck`, `releasing.isNotEmpty()`, or notice due | Worker `fetch` marks `page = UNCHECKED` before SQL and retries `releasing` generations; `Consumer.read` then runs listener notices strictly in `LOST`, `REVOKED`, `ASSIGNED` order on the caller thread, rechecking after each. If a recheck produces the same or an earlier notice stage (`event <= previous`), `poll` publishes `ConsumerView` and returns empty so the next poll handles it. |
| Poll · Handoff | Caller runs `handoff` after a local drain or a completed `fetch` with no notice due | `deliver` throws `readFailure` (consuming `DataLossException`) or hands out skips and records, marks `page` as `CHECKED` or `NONE`, and publishes `ConsumerView`. |
| Poll · Unresolved | `PollState.pending != null` | A lost write reply whose recovery fence also failed. `fetch` and `prepareClose` resolve it before reading; `seek` throws `IllegalStateException`. |
| Partition · Absent | Not in `positions` | Join or acquisition loads generation, saved offset `K`, and rebuild bounds into a new `Cursor`. |
| Partition · Active | In `positions`, not in `pauses.partitions` or `deadlines` | Fetches ahead to `fetched`, delivers at `C`, and acknowledges to `K`. Loss retires the run and removes lost cursors. |
| Partition · Paused | In `pauses.partitions`, optional held suffix in `Pauses.held` | Pause and resume are local. During `reading != null`, `ConsumerView.deferPause` coalesces changes and applies them only to the same `Cursor` instance. |
| Partition · Giving up | In `deadlines` | Drops buffered and held suffixes and freezes delivery (can coexist with pause). Without a listener, withdrawal clears the deadline; with a listener, it stays latched until release. Poll releases after settlement or at the deadline. |

## Callback handoff

`observe` latches a listener's deadline on the first announcement, including one seen by a commit.
A withdrawal can leave the same owner in PostgreSQL. Release still advances the generation.
After a heads read, `fetch` can continue to a group with data only when no release or notice is pending.
In particular, if the deadline passed before revocation, `giveUp` removes the cursor and queues loss.
Reading again here could install the new generation before the caller reports the loss.

Immediately before each callback, `notify` publishes the current cursors and pauses to `ConsumerView`
and requires another ownership check before delivery. The callback arguments describe this snapshot.

| Notice | State on entry | If the listener throws |
|---|---|---|
| Lost | The partitions are absent from the view, pauses and deadlines. Forgetting a known, unrevoked partition queued its loss. The callback takes and clears `lost`. | Loss stays consumed. A later acquisition starts fresh. |
| Revoked | The partitions remain assigned. Move the giving partitions out of `fresh` and into `revoked`, calling the listener only for those in `known`. | Revocation stays consumed. Open work still delays release until settlement or the original deadline. |
| Assigned | The partitions are assigned. Add `fresh` to `known` before entering the listener. | Clear `fresh` only on success. Surviving assignments can retry, and loss or revocation can now end them. |

Forgetting removes a partition from `known`, `fresh`, `revoked` and `deadlines` before release SQL.
A failed release leaves generations to retry before reading. It cannot restore the cursor or repeat a callback.
An abandoned read can leave notices pending without publishing its page. The next poll checks ownership
before delivery. Close checks behind the worker, reports outstanding loss, then revokes remaining known,
unrevoked partitions without assigning unseen ones.

## Admission rules

Ordinary calls return `Unit` unless a result is listed. Rejection at admission is local, leaves batches intact, and throws `IllegalStateException`.

* In `Phase.NEW`, `subscribe`, offset queries, `wakeup`, and `close` are allowed. In `Phase.OPEN`, every operation except resubscription is allowed. Empty topic lists and duplicate topic IDs throw `IllegalArgumentException` after admission (before checking for resubscription). Subscribing schedules heartbeats and optional cleanup, without joining the group.
* When `owner != null` or `phase >= CLOSING`, ordinary calls are refused. Only the listener thread in `Callback.LISTENER` may nest inspection, offset queries, pause/resume, commit, or seek (moving to `Callback.NESTED` so an effects block cannot nest again). A thread cannot call `close` inside its own call or callback; another thread calling `close` waits for `owner == null`, and even if that `close` times out, the active callback keeps the worker until it returns.
* `wakeup` always sets `Consumer.wake = true`, even after close (`Phase.LEAVING`). Poll checkpoints test `isClosing`, thread interrupt (cleared), and `wake` (consumed), in that order. Only `poll` consumes `wake`, and `wakeup` never runs SQL.
* `close` moves `phase` to `CLOSING` permanently and never auto-commits. For a listener, `notifyClose` runs `prepareClose` behind any running read, reports loss on failure, and revokes remaining known partitions. On completion, timeout, or interrupt, `stopping = true` halts renewal, `phase` enters `STOPPING`, and the last active caller calls `startLeave()` once (`Phase.LEAVING`). Negative poll or close timeouts throw `IllegalArgumentException`. Poll and close saturate at `Long.MAX_VALUE` nanoseconds.

## Operations

Unless noted, existing batch tokens survive. Database calls can throw `SQLException`. While `reading != null`, offset queries and writes queue behind the worker on the serial executor, while local inspections read `ConsumerView` immediately without waiting. Writes and failed fetches publish `ConsumerView`.

| Call | Result, database access, and effect on batches |
|---|---|
| `assignment`, `paused` | Local sets from `ConsumerView`, empty after subscribing until join. |
| `position`, `committed`, `currentLag` | Local `C`, `K`, and observed head minus `C` from `ConsumerView`. Unassigned throws `IllegalArgumentException`. |
| `isCaughtUp(p)`, `isCaughtUp()` | Local from `ConsumerView`. Requires a compacted subscription or throws `IllegalStateException`. False for absent or `DELETE` partitions; aggregate requires at least one compacted owner and all compacted owners ready. |
| `pause`, `resume` | Local and idempotent. Any unassigned partition rejects the whole call with `IllegalArgumentException`. Pausing clears a staged `ExpiredMessagesException` for that partition without moving past the gap; resuming reports it again until a seek resolves it. |
| `beginningOffsets`, `endOffsets`, `offsetsForTimes` | Empty map locally, or one SQL query even for unassigned partitions. Returns floors, exclusive heads, or first matching timestamps (nullable). Does not refresh `ConsumerView`. |
| `poll` | Zero timeout waits for one attempt; positive timeout may return empty while `reading` continues. Drains a `CHECKED` buffer locally or runs `fetch`. Returns a batch or throws `InterruptedException`, `WakeupException`, callback error, or read error. Repeated membership churn throws `SQLException`. |
| `commit()` | Saves all `C > K`. Requires `DeliveryRun.bareCommitAllowed`, otherwise rejects and retires the run. |
| `commit(batch)` | If `batch.ends` is empty, succeeds locally without SQL. Otherwise requires `bareCommitAllowed` and `run.isCurrent(batch)`, saving cumulative ends still ahead of `K` on matching `Cursor` instances and ignoring released cursors. |
| `commit(batch, block)` | Without records or new skips, returns after admission and subscription checks. Otherwise requires `run.isCurrent(batch)`. For each participating partition, requires the same `Cursor` instance and `start <= K < end`. Runs one SQL transaction for those partitions only. Rejects duplicates and out-of-order work. |
| `seek`, `seekToBeginning`, `seekToEnd` | Rejects with `IllegalStateException` when `PollState.pending != null`. Empty selection, unassigned partition, or negative offset throws `IllegalArgumentException`. Otherwise saves the literal offset, floor, or head immediately and retires every batch through `retireRun`. Only `seekToBeginning` accepts an effects block and restores rebuild eligibility. |

## Invalidation and survival

* A completed `deliver` returns a batch carrying all outstanding ends, even when the record list is empty. An empty batch from a timed-out wait or deferred callback carries no ends, so `commit(empty)` on it is a no-op. Empty skips alone need no acknowledgement. When no partition moves, plain commits run no SQL; otherwise writes check member, generation, and `K` atomically.
* Every token retirement goes through `Consumption.retireRun`. A full reset (`scope == null`, used on rejection, rollback, forced release of unsaved work, ownership loss, and `DataLossException`) rotates `DeliveryRun.token`, sets `bareCommitAllowed = false` if any unsaved records were discarded, clears `PollState` (`page = NONE`, `readFailure = null`), clears held pause buffers, and rewinds every cursor to `K`. A clean seek (`scope = selected`, when no unselected partition has unsaved work) rotates `token`, clears `readFailure`, drops only the selected partitions' buffered and held pages, replaces their cursors, and keeps proven suffixes elsewhere.
* `CommitException` reports `NOT_COMMITTED` or `UNKNOWN`. A lost reply triggers SQL recovery; proof of success can preserve the run, while partial ownership resets it. `UNKNOWN` does not always leave `pending != null` (for instance when no assignment survives fencing). While `pending != null`, `seek` is blocked and old tokens stay retired.
* Discarding unsaved records sets `DeliveryRun.bareCommitAllowed = false`. Any delivery sets it back to `true`, even an empty one. With a listener, a non-continuation `fetch` or `prepareClose` can restore `bareCommitAllowed = true` earlier if no loss notice is waiting; old tokens never revive because `retireRun` already replaced `DeliveryRun.token`.
* Read transport errors preserve deliveries. The decoder can stage a compacted skip on a private page even after encountering a gap. When `page.expired != null`, `updateCursors` imports neither `fetched` nor `skipTo` from that page for any partition, including new cursors. Earlier tokens survive, and pausing clears only the staged error so resuming or transferring the partition reports the gap again until an explicit seek resolves it. `DataLossException` resets the run and is cleared from `readFailure` when thrown. A failed assignment callback retries; loss and revocation are consumed before entering user code.
* Readiness in `ConsumerView` requires an observed eligible target, `C` at or past both the target and observed fold, and `K >= lastRecordEnd`. `PollState.suppressesReadiness` (`pending != null || readFailure != null`) suppresses all readiness, and full reset clears observed targets until a later read refreshes them.
* Reads check membership and writes check affected owners. A `CHECKED` buffer can miss takeover until a heartbeat or `heartbeatInterval` elapses. Lease expiry stops reads, while writes stay allowed until member removal or a PostgreSQL server change. Any changed generation or `K` seen by a read invalidates the run; a successful seek increments the local generation and recovery installs the returned generation before comparison.

## Invariants

One lock admits at most one outer caller (`Admission.owner`). Nested admission moves `Callback.LISTENER` to `Callback.NESTED` until return. `startLeave()` queues leave once when `phase == STOPPING && owner == null`, and `submit` refuses work once `isLeaving`. Every `PageStatus.CHECKED` page has non-empty `buffered`; a full reset clears both active and held pages and sets `PageStatus.NONE`. At a settled handoff `K <= C <= fetched` (though `C` may exceed `head` after a seek), and a compacted skip can place `K` ahead of `lastRecordEnd`. Release removes the cursor before sending SQL. Losing an unseen assignment cannot emit `onPartitionsLost` because only assignment entry adds it to `Notifications.known`.
