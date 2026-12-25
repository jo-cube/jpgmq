# Publishing

[Create the topic](../README.md#first-message) at READ COMMITTED. With auto-commit
off, commit before sharing it and roll back on failure. Reopen with the same
definition or `pool.connection.use { Jpgmq.openTopic(it, "orders") }`.
Share a `Publisher` across threads.

| Choose | When | Result |
|---|---|---|
| `publish(record)` or `publish(records)` | Wait for storage. | Committed partitions and offsets in input order. |
| `publish(connection, records)` | Save events with your SQL. | Provisional offsets until you commit. |
| `send(record)` | Keep producing while writes run. | A `SendFuture`. Check every receipt, even after flush. |

`publish` starts immediately on free partitions. Calls waiting on this
publisher for the same partitions can share a commit. They take no connections
while queued and never wait for linger. Input checks happen before admission.
Each call stays whole. Each caller gets its own exception with the shared
cause if the statement fails.
A later `publish` can overtake a `send`. Wait for its receipt if order matters.

## Publish with application data

The [order example](../examples/consumer/src/main/kotlin/example/Main.kt)
manages the transaction. In an [effects block](consuming.md#saving-results-with-the-acknowledgement)
use the supplied connection directly.

```kotlin
pool.transaction { db ->
    db.createStatement().use { it.executeUpdate("INSERT INTO orders VALUES (1)") }
    publisher.publish(db, listOf(PublishRecord(orders, "created".toByteArray())))
}
```

Use READ COMMITTED and exclusive access. You own cancellation, timeouts and
recovery. An interrupted socket read can close the connection. Publish last.
Each partition stays locked until commit or rollback. Discard offsets rolled
back to a savepoint. For several topics, lock in topic ID then partition
order to avoid deadlocks. Two-phase commit is unsupported.

A [long transaction](production.md#long-transactions) can retain old row versions
until it ends. Tables grow and single writes slow as statements accumulate.
With 60,000 old versions, median write time rose from 364 to 947 µs in one test.
Batching cuts the statement count. In another test `send` held 20,000 messages/s
for 40 seconds as median storage time rose from 1.97 to 2.08 ms.

## Records and routing

Use one topic per call. The limits of 8,192 records and 16 MiB of keys,
values and encoded headers apply both per call and per shared statement.
Each record must fit `maxMessageBytes`. Inputs are copied during the call.
Duplicate header names retain order. Generated
[trace headers](observability.md#what-a-trace-header-costs) may be omitted to fit.

Keys use Kafka's positive Murmur2 hash modulo the partition count, or unsigned
Murmur3 if configured. Null keys share one partition per batch. Single
keyless `publish` calls rotate through partitions and can group by assigned
partition. On DELETE an explicit zero-based partition overrides routing.

## Compacted topics

[Compaction](compaction.md) requires a non-null key and no partition override.
Reuse the exact key bytes. A null value deletes the key. An empty array is a value.

## Gathering messages

`send` charges payload, encoded headers and 64 bytes per record against
`bufferMemory` through completion. A full buffer readies batches and blocks
admission for at most `maxBlock`. Never hold the last [pool connection](production.md#settings)
while waiting.

The first admission starts `linger`. Reaching `batchSize` can wake an idle
sender. Extra workers wait for linger, pressure, a hard limit or flush.
Batches can grow until taken or sealed, up to 8,192 records or 16 MiB of
charged bytes. Sends execute serially per topic. Topics can finish out of order.

`get(timeout, unit)` wraps failures in `ExecutionException`. Timing out or
cancelling a `toCompletableFuture()` stage leaves the write intact. Bound
callbacks and observers yourself. Close never waits for their virtual threads.

`flush` seals and waits for previously admitted sends across topics, possibly
returning before pool recycling. `close` stops admission and drains all work.
Use nonnegative timeouts. A close timeout fails unsent work as `NOT_COMMITTED`
and dispatched writes without replies as `UNKNOWN`. Neither timeout cancels
a commit. [Retry close before releasing the pool](production.md).

## When publication fails

- `PublicationException.outcome == WriteOutcome.NOT_COMMITTED` covers invalid
  input, checkout failures and server rejections including confirmed
  cancellation (`57014`). Roll back caller transactions. Correct the cause.
- `WriteOutcome.UNKNOWN` includes lost replies, server termination, failed
  offset decoding and cancelled [standby waits](production.md#crash-and-failover).
  Reconcile before retrying. jpgmq never retries a publication.
- `PublishInterruptedException.pending` is null before admission. Otherwise
  the write continues. Count it against your concurrency limit and wait for
  that future before relying on order.
