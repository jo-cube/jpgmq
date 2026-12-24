# Publishing

[Create a topic](../README.md#first-message) at READ COMMITTED. For standalone
setup, leave auto-commit on. `createTopic` runs one transaction and restores
auto-commit. To include other SQL, turn it off, commit before sharing the topic
and roll back on failure. Repeat creation with the same definition or use
`pool.connection.use { Jpgmq.openTopic(it, "orders") }`. Share a `Publisher`
across threads for the life of the service.

| Choose | When | Result |
|---|---|---|
| `publish(record)` or `publish(records)` | Store now. Each call runs one auto-commit statement on its own virtual thread. | Stored partition and offset for each record, in input order. |
| `publish(connection, records)` | Save events with your SQL on this thread. | Provisional offsets until you commit. |
| `send(record)` | Let concurrent callers share a statement. | A `SendFuture` for this record. Inspect every receipt, even after flush. |

Use `publish` for an immediate write or a batch you already have, keeping in
mind that it holds each partition until the commit reaches disk.
When many callers wait for individual messages on one partition, use
`send(record).get()` to share commits (3,151 messages/s versus 244 with
`publish` in one disk-backed test with 32 callers).

## Publish with application data

The [order example](../examples/consumer/src/main/kotlin/example/Main.kt)
uses a helper that disables auto-commit, commits on success and rolls back on
failure. Inside a [consumer effects block](consuming.md#saving-results-with-the-acknowledgement)
use the supplied connection directly.

```kotlin
pool.transaction { db ->
    db.createStatement().use { it.executeUpdate("INSERT INTO orders VALUES (1)") }
    publisher.publish(db, listOf(PublishRecord(orders, "created".toByteArray())))
}
```

Use READ COMMITTED. Keep exclusive access through return. You own cancellation,
timeouts and recovery on your connection. Publish last, roll back on failure
and discard offsets rolled back to a savepoint. An interrupted socket read can
close the connection. To write several topics, issue separate calls in one
transaction, locking in topic ID then partition order to avoid deadlocks.
Two-phase commit is unsupported.

## Records and routing

One call accepts one topic, at most 8,192 records and 16 MiB of keys, values and
encoded headers. Each record must fit `maxMessageBytes`. The publisher copies
inputs during the call. Duplicate header names retain order. A generated
[trace header](observability.md#what-a-trace-header-costs) can be omitted to fit.

Keys route by Kafka's positive Murmur2 hash modulo the partition count, or by
unsigned Murmur3 if configured. Null keys share one partition per batch.
On DELETE an explicit zero-based partition overrides either choice.

## Compacted topics

For [either compaction policy](compaction.md), supply a non-null key and omit
the partition. Use identical key bytes for updates. A null value deletes the
key. An empty byte array is a value.

## Gathering messages

`send` charges the payload, encoded headers and 64 bytes per record against
`bufferMemory` through completion. A full buffer makes batches ready and
blocks admission for at most `maxBlock`. Never hold the last pool connection
while waiting. See [settings and pool sizing](production.md#settings).

The first admission starts `linger`. Reaching `batchSize` can wake an idle
sender. Extra workers wait for linger, pressure, a hard limit or flush.
A ready batch can grow until taken or sealed, up to 8,192 records or 16 MiB
of charged bytes. Different topics can finish out of order. Only one send
batch per topic executes at a time. An immediate publish can overtake a send.

`get(timeout, unit)` wraps storage failures in `ExecutionException`. A timeout
only stops your wait. Cancelling a stage from `toCompletableFuture()` leaves
the write intact. Callbacks and observers use independent virtual threads.
Limit outstanding observers yourself. Close does not wait for application code.

Use nonnegative timeouts for `flush` and `close`. A flush seals and waits
for sends admitted before the call, even across topics.
It can return before pool recycling finishes. `close` stops admission, drains
sends and waits for active calls. If close times out, unsent work fails as
`NOT_COMMITTED` and dispatched writes without a reply as `UNKNOWN`. Neither
timeout cancels an in-flight commit. [Retry close before releasing the pool](production.md).

## When publication fails

- `PublicationException.outcome == WriteOutcome.NOT_COMMITTED` means the
  operation did not commit. Correct invalid input, pool limits or server
  rejection before retrying. A confirmed statement cancellation (`57014`)
  is a rejection. Roll back caller-owned transactions.
- `WriteOutcome.UNKNOWN` includes a lost response, server termination,
  failed offset decoding or a cancelled [standby wait](production.md#crash-and-failover).
  The primary may already have committed. Reconcile before retrying.
  jpgmq never retries a publication.
- `PublishInterruptedException.pending` is null before admission. Otherwise
  follow that future to learn the result and count it against your concurrency
  limit until completion. Interrupting the wait leaves the worker running.
