# Consuming and recovery

`Consumer(dataSource, topic, GroupConfig(name))` creates/matches one durable group,
joins with a fresh member identity, and maintains heartbeats/assignments automatically.
Groups belong to exactly one topic and matching group configuration is required.
LATEST is the default initialization policy; EARLIEST starts at the physical replay
floor. Positions initialize on first successful polling and survive reassignments.
For compacted topics, continuation assumes that acknowledged application state exists;
use [explicit bootstrap](bootstrap.md) to rebuild from empty state.

## Delivery and commits

Use one foreground caller for `poll`, `commit`, bootstrap inspection and renewal.
Another thread may close the consumer. `poll(maxRecords=256,maxBytes=1048576,
wait=Duration.ofMillis(100))` returns a `ConsumerBatch`. Records are ordered within
each logical partition; no order or common snapshot is promised across partitions.
Wait bounds idle retries; connection/query time is additional.

One record-bearing or bootstrap-completion batch may be outstanding. Process and
commit it before polling again, retry processing that same batch, or close/recreate
the consumer to replay uncommitted work. There is no arbitrary-position or partial-batch
acknowledgment API. `nextOffsets` contains exclusive boundaries for represented records
or explicit bootstrap completion proofs. Ordinary empty batches acknowledge nothing.

The record list and boundary map are unmodifiable; delivered binary buffers/header
contents are mutable and owned by the result. They cannot change private commit
boundaries or stored data. `ConsumerRecord` has identity equality, not deep binary
equality. Apply records in partition order when materializing keyed state.

Record delivery discovers assignments and reads under one short ownership-fenced
transaction. After an empty poll, a single read-only statement can verify unchanged
membership, generations, durable positions and replay validity at the committed end.
It returns no records and advances nothing. Any pending bootstrap, changed metadata,
new data or uncertainty takes the locked path; the first poll is always authoritative.
Reassignment waits for its completion; a returned batch can become stale immediately
afterwards. Commit revalidates membership/generations and progress atomically across
its included partitions. A revoked batch throws `OwnershipLostException` and discards
local cursors; a subsequent poll reloads durable positions if membership remains valid.
Expired membership requires a new consumer. Repeated successful commits are idempotent
while their authority remains valid, including older batches after later commits.

`ConsumerCommitException.outcome` distinguishes `NOT_COMMITTED`, `UNKNOWN` (lost commit
response), and `COMMITTED` (acknowledged commit followed by ordinary cleanup failure).
If `close()` or scope cancellation stops an admitted `commit(batch)` before COMMIT
is sent, the exception carries `NOT_COMMITTED` and the original cause. This covers
connection checkout, statement work and the final check before COMMIT. A new
consumer can replay the uncommitted batch. Argument errors, processing deadlines,
lost ownership, replay gaps, prior consumer failure and thread interruption keep
their usual exceptions.

Do not infer rollback from a transport error or automatically retry ambiguous
application work. Processing exceptions never commit automatically. If the polling
thread is interrupted after reading, the consumer discards undelivered local cursors.
Clearing the thread interrupt permits replay from durable progress while the consumer
remains open. At-least-once delivery does not protect external side effects
or provide exactly-once processing.

## Lifecycle and failures

One coroutine heartbeats/reconciles every lease/3 (default ten seconds for a 30-second
lease), using shared IO workers and separate short transactions. It continues while
application processing runs. No thread or connection is retained per partition or
across application work/poll waits. Allow capacity for up to two concurrent connections
per consumer, plus publishing/storage maintenance. Supply bounded acquisition/network
timeouts and clean independent writable READ COMMITTED connections. Follow the
[connection pool requirements](publishing.md#connection-pool-requirements).
Statements are capped at five seconds, preserving stricter caller limits.

`processingTimeout` (default five minutes, also accepted by bootstrap factories)
bounds the time a returned record/completion batch may remain unacknowledged. Choose
a longer duration for legitimate long processing, for example
`Consumer(dataSource, topic, group, processingTimeout = Duration.ofMinutes(30))`.
Healthy empty polling starts no timer. The existing membership coroutine checks the
monotonic deadline without extra database connections or more frequent heartbeats.
A stalled batch terminates the instance with `ProcessingTimeoutException` exposed
through `failure`/`ConsumerFailedException` and attempts graceful leave. If PostgreSQL
is unreachable, lease expiry permits reassignment. In-flight bounded JDBC work may
delay leave; generation fencing remains authoritative. An overdue foreground call
also stops lease renewal while its lock is busy, so a paused client cannot keep
ownership indefinitely. The deadline is checked before
sending COMMIT; a COMMIT already sent can finish later and retains its normal outcome
classification. Uncommitted work replays on a
new consumer. No timer commits progress or stops external application side effects.

An optional caller scope parents library jobs only. If `close()` or scope cancellation
interrupts an active `poll`, `bootstrapProgress` or `renewBootstrap`, the call throws
`CancellationException`. When jpgmq translates a database error into cancellation,
it preserves that error as the cause. This can happen even if the database error
arrives just before shutdown. A retention gap, deletion-history gap or expired
bootstrap keeps its exception type even if a stop arrives during cleanup.
Foreground calls started after `close()` throw `IllegalStateException`. Shutdown
stops the consumer, cancels active owned JDBC work, joins its jobs and attempts
leave. It never closes the DataSource or cancels the caller's scope. If PostgreSQL
is unavailable, lease expiry and another member's reconciliation recover assignment
authority.

Only the operation that borrowed a connection returns it. Return blocks new
cancellation attempts and waits for any statement cancellation and connection
abort already in progress. This protects the next pool borrower. A slow cancel
can extend the foreground call and shutdown. Even if discarding the cancelled
connection fails, an acknowledged batch stays committed and a lost reply stays
`UNKNOWN`. An abort failure is reported separately through `failure` and
`ConsumerFailedException` on close. Graceful leave uses a separate loan that
shutdown does not cancel.

Unexpected database/heartbeat failures terminate the instance, including failures
during bootstrap inspection or renewal. `failure` retains the cause; subsequent
calls/close surface `ConsumerFailedException`. Close it and create a new instance
after recovery. There is no silent identity revival. With `use`, a
processing exception remains primary if close also reports the terminal failure.

## Explicit reset

A retention gap provides topic, group, partition, durable starting position and replay
floor. It stops the consumer even on an empty poll. Stop all group members that could
own affected partitions, then explicitly select EARLIEST (current floor) or LATEST
(current committed end):

```kotlin
import io.github.jocube.jpgmq.InitialOffset
import io.github.jocube.jpgmq.Jpgmq

val positions = dataSource.connection.use { connection ->
    connection.autoCommit = false
    try {
        Jpgmq.resetOffsets(connection, group.name, setOf(partition), InitialOffset.EARLIEST)
            .also { connection.commit() }
    } catch (failure: Throwable) {
        connection.rollback()
        throw failure
    }
}
// Create a new Consumer with the same topic/group configuration.
```

Reset requires an existing group and nonempty valid partition set. All selected
partitions must have no live owner; a conflict rejects the whole request. Expired
owners are fenced by generation changes. Only selected progress/assignments change;
reset may intentionally move forward or backward and aborts their bootstrap metadata.
It returns staged positions and never commits/closes the caller connection. Use one
short READ COMMITTED transaction; rollback after errors. A lost commit reply requires
inspection before another reset, particularly because LATEST can choose a newer end.

Reset serializes against join/rebalance/poll/commit through the existing group fence,
then locks selected members/assignments/floors in deterministic order. An earlier
validated commit finishes before reset; an outdated owner cannot overwrite it later.
Retention can invalidate positions again after reset commits.

For compacted deletion-history gaps, EARLIEST reset does not authorize reconstruction:
live base records can predate the invalidity boundary. Stop members, clear/rebuild
external state and use fresh bootstrap. LATEST reset deliberately skips history;
it does not repair application state. Expired bootstrap likewise requires a fresh
rebuild, never automatic resume. Library progress/status does not prove state survived
a crash or prevent an already revoked application worker from modifying external state.
