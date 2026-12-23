# Publishing

Create a topic with `Jpgmq.createTopic(connection, TopicConfig(...))` inside a short
caller-managed READ COMMITTED transaction. Commit or roll back and close the connection
yourself. Names and configuration are fixed: matching repeated creation returns the
same database identity, while a conflicting definition fails. Logical partition count
is positive and independent of physical storage windows.

For plain topics, `retention` is a minimum record lifetime, rounded to complete eligible
windows; `null` retains unlimited history. Compacted topics instead use `compactionLag`
(default zero) as the minimum seal age before folding and `tombstoneRetention` (default
`null`, indefinite) as the minimum original append age before deletion-history expiration.
Set `compacted=true` and leave `retention=null`. Latest live values survive indefinitely;
fully folded source windows are reclaimable independently of tombstone lifetime.
Compaction still requires a sealed physical window: zero lag does not fold active-window
records immediately. At low volume, the fifteen-minute rotation target comes first;
at higher volume, the 1 GiB target can seal sooner. Configured lag is added after sealing,
and scheduling or bootstrap protection can delay publication further.
Changing any persisted setting requires a new topic name.

## Synchronous batches and routing

```kotlin
import io.github.jocube.jpgmq.Header
import io.github.jocube.jpgmq.PublishRecord
import io.github.jocube.jpgmq.Publisher

val publisher = Publisher(dataSource, topic)
val results = publisher.publish(listOf(
    PublishRecord("created".toByteArray(), "account-42".toByteArray(),
        listOf(Header("kind", "event".toByteArray()))),
    PublishRecord("updated".toByteArray(), "account-42".toByteArray()),
))
```

Single-record publishing returns one `PublishedRecord`; a list returns results in
input order with topic identity, logical partition and assigned offset. All records
in that call commit atomically, including a multi-partition batch. Internal insert
chunks do not change this boundary. The publisher owns no long-lived resource and
needs no close; the application owns its DataSource. Borrowed connections must
start in auto-commit mode; transaction-bound connections are rejected to avoid
committing unrelated application work.

Non-null keys use MurmurHash3 x86_32, seed 0, mapped by
`Integer.remainderUnsigned(hash, partitionCount)`. Null keys round-robin from a
randomized per-publisher starting partition. `PublishRecord.partition` overrides
routing, including for compacted topics. Compacted identity is `(topic, partition,
complete binary key)`: overriding the hash partition can retain independent values
for the same key. Keep a key on its hash partition for one representative per topic.
Compacted topics reject null keys; null values are tombstones. Binary headers preserve
order and repeated names.

Input arrays, header lists and their buffers are borrowed until synchronous publish
returns, including exceptional completion. Keep them stable during the call.
`Header` and `PublishRecord` use content equality for binary arrays; mutating them
also changes their hash codes. Avoid using mutable records as collection keys.

`PublicationException.outcome` distinguishes `NOT_COMMITTED`, `UNKNOWN` (commit
response lost), and `COMMITTED` (commit acknowledged, then cleanup failed). Only the
last carries committed results. No automatic retry occurs; resolve uncertainty before
retrying application work. A known rollback leaves neither records nor advanced
partition counters. Input/configuration errors fail before attempting publication.

## Connection pool requirements

For publishing, consuming and maintenance, each checkout needs a fresh connection
handle. Repeating `close()` on that handle must be safe even after the pool has
reused the session. When `abort()` returns, it must have finished or permanently
disabled the session. The pool must remove aborted sessions from circulation.

A failed `close()` can occur after handoff. jpgmq retries `close()` once on the same
handle and never calls `abort()` after starting release. On ordinary return it
reports the first close error even if the retry succeeds. When discarding a
cancelled connection it logs one warning if both attempts fail. The pool slot
may then remain occupied.

If a pool rejects `abort()` and hides the underlying connection from JDBC
`unwrap`, jpgmq cannot force eviction. Unless the pool discards the session,
the next borrower may inherit changed session settings.

## Asynchronous batching

`AsyncPublisher` batches individual submissions through the synchronous
`Publisher` transaction protocol. Inside a coroutine:

```kotlin
import io.github.jocube.jpgmq.AsyncPublisher

AsyncPublisher(dataSource, topic).use { publisher ->
    val pending = records.map { publisher.submit(it) }
    publisher.flush()
    val results = pending.map { it.await() }
}
```

Awaiting every submission immediately serializes publication. Keep several receipts
outstanding to benefit from batching. Do not accumulate unlimited application-side
receipts or input collections; the library bounds its accepted work, not caller data.

### Bounds and ordering

`AsyncPublisherConfig` has five limits:

| Setting | Default | Meaning |
| --- | --- | --- |
| `maxBatchRecords` | 512 | Maximum records per transaction |
| `maxBatchBytes` | 1 MiB | Target binary bytes per transaction |
| `linger` | 10 ms | Maximum intentional buffering from the oldest accepted record |
| `maxBufferedRecords` | 4,096 | Accepted records, including in-flight work |
| `maxBufferedBytes` | 8 MiB | Accepted binary bytes, including in-flight work |

Bytes count keys, values, and the encoded header frame, as with reader limits; they
exclude fixed metadata, wire framing, and object overhead. A record larger than the
batch byte target publishes alone. A record exceeding the buffer byte limit is
rejected before admission. Count limits also bound queue/receipt metadata. New
arrivals do not restart the oldest record's timer. Database waits and earlier batches
can delay completion beyond `linger`; it is not a delivery deadline.

With OpenTelemetry configured, propagation metadata counts toward these limits.
Contextless submissions reserve 84 bytes for the batch's traceparent header; a
no-op provider can leave that reservation unused. See [propagation details](observability.md).

`submit` suspends for capacity and returns a `PendingPublication` once accepted.
Admission is queue insertion; there is no cancellation point between acceptance
and returning the receipt. Cancellation while waiting for capacity rejects the
submission. Invalid keys, partitions, or headers reject only that input.

One worker publishes accepted records in order, using at most one connection and
one transaction at a time. Sequential submissions retain per-partition order;
concurrent submitters are ordered by admission. Key partitioning and null-key round
robin are inherited from `Publisher`. Each formed batch is atomic across its
partitions; an arbitrary collection of separate submissions is not a single atomic
unit. Use synchronous `Publisher.publish(records)` when that boundary is required.
There is no coroutine or thread per record. A second lifecycle coroutine only waits
for cancellation and requests JDBC cancellation when necessary.

### Borrowed buffers and receipts

Keep the record's key, value, header list, names, and header values stable from the
start of `submit` (including a capacity wait) until rejection or receipt completion.
Payloads are borrowed without defensive copies. Reusing one mutable buffer for
multiple pending submissions is unsafe.

`PendingPublication.await()` returns that record's `PublishedRecord`, or throws its
publication failure. `isCompleted` indicates that the buffer loan has ended.
Cancelling an await does not withdraw an accepted record or release its buffers;
the receipt can be awaited again from a live coroutine. The receipt deliberately
does not expose a cancellable `Job`.

### Failure contracts

A failed attempted batch stops the publisher. Every receipt in that batch receives
a `PublicationException` describing the outcome.

- `NOT_COMMITTED` means the transaction never committed or was definitively rejected.
- `UNKNOWN` means the publisher cannot confirm the result (SQLSTATE `08007`).
  This includes a lost reply and can include a stop just before JDBC sends COMMIT.
  Records may already exist. Inspect durable state before deciding to retry.
- `COMMITTED` means the database acknowledged the commit and ordinary cleanup failed.
  Each receipt's `records` contains only its own committed result.

Accepted records still queued behind the failed batch receive `NOT_COMMITTED`:
they were never attempted. They do not inherit an ambiguous SQLSTATE from the
preceding batch. Later submissions are rejected. `failure` exposes the first
failure, and a new publisher is required after application-directed recovery.
No automatic retries, producer identities, duplicate suppression, or exactly-once
guarantee are provided.

`flush()` captures the accepted prefix at its invocation and waits for those records
to settle. It forces buffering to finish and reports failures affecting that prefix;
a later failed batch does not invalidate an already successful prefix. A formed
batch may include later arrivals. Concurrent flushes share bounded control state,
rather than adding one queued command each. Cancelling the wait does not undo work.

### Lifecycle and cancellation

`shutdown()` stops admission, drains accepted records, joins the lifecycle jobs,
and reports the first publication failure. `close()` is its blocking equivalent;
`use` drains even if application code throws. Cancelling only a shutdown wait does
not force shutdown. Prefer `shutdown()` in coroutine code when blocking close is
undesirable.

`abort()` and cancellation of an optional caller-provided `scope` stop admission,
fail unattempted records, and request cancellation of the active JDBC statement
before aborting only the borrowed connection. Only the worker returns the connection.
Once return begins, no new cancellation can target that loan. The worker waits for
any cancellation already in progress before closing the loan, protecting the next
pool borrower. A slow statement cancel or connection abort can therefore delay
receipt completion and shutdown.

Errors while discarding a cancelled connection do not change the transaction
outcome. An acknowledged commit still returns the ordinary receipt even if the
driver rejects both abort attempts. A lost commit reply remains `UNKNOWN`. Ordinary
cleanup failures after a successful commit still report `COMMITTED`.
`abort()` waits for cleanup. Inspect each receipt before deciding whether to retry.

Supply clean independent connections, bounded pool acquisition/network timeouts,
and enough pool capacity for other library activity. An opaque pool or driver that
blocks despite cancellation can delay shutdown. The async publisher does not change
caller timeouts, close the caller's `DataSource`, or cancel the caller's scope.
An omitted scope creates a library-owned lifecycle that must be closed. `isClosed`
reports worker completion; shutdown methods additionally join cancellation cleanup.

The implementation uses coroutine [independent completion receipts](https://kotlinlang.org/api/kotlinx.coroutines/kotlinx-coroutines-core/kotlinx.coroutines/-completable-deferred.html)
and [non-cancellable cleanup](https://kotlinlang.org/api/kotlinx.coroutines/kotlinx-coroutines-core/kotlinx.coroutines/-non-cancellable/).
See the [PostgreSQL measurements](../benchmarks/README.md) for batching,
connection, WAL, latency, and allocation observations.
