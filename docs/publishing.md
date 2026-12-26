# Publishing

[Create the topic](../README.md#first-message) at READ COMMITTED. The pool
overload commits before returning. Reopen with the same definition or
`Jpgmq.openTopic(pool, "orders")`. Both accept the same `requestTimeout` as
`initialize`. If you supply a connection with auto-commit off, commit before
sharing the topic and roll back on failure.
Share a `Publisher` across threads.

| Choose | When | Result |
|---|---|---|
| `publish(record)` or `publish(records)` | Wait for storage. | Committed partitions and offsets in input order. |
| `publish(connection, records)` | Save events with your SQL. | Provisional offsets until you commit. |
| `send(record)` | Keep producing while writes run. | A `SendFuture`. Check every receipt, even after flush. |

Until checkout, `publish` calls on the same publisher and partition can
share one atomic statement. Up to `maxInFlightPerPartition` statements
can run at once on that partition. There is no linger. Batches
[waiting for a place](production.md#timeouts-and-shutdown) use no connection.
Failures give each caller a separate exception with the same cause.

Multi-partition lists and calls exceeding 4,096 records or 8 MiB go
straight to checkout. Expect no speedup across different keys. For
independent commits, send every record before waiting. Locally, 32 callers
with ten keyed records each across 64 partitions stored 44,610 messages/s
with zero-linger `send` versus 5,413 with `publish`. When hundreds of
callers wait on one multi-partition topic, `send(record).get()` with
`linger` set to zero can also outperform `publish` because it gathers all
partitions into one statement: on PostgreSQL 18.7 with a real disk
(`fsync` and `synchronous_commit` on, 200-byte keyless records across
eight partitions, ten-connection pool), it stored 1.4 to 1.8 times as
many messages per second at 32 to 2,000 callers. `publish` remains the
simpler choice otherwise. Wait for the send receipt to prevent a later
`publish` overtaking it.

## Publish with application data

Follow the [order example](../examples/consumer/src/main/kotlin/example/Main.kt).
In [effects](consuming.md#saving-results-with-the-acknowledgement), use the supplied connection.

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

[Long transactions](production.md#long-transactions) can retain old row versions.
Tables grow. With 60,000 old versions, median single writes slowed from
364 to 947 µs. Batching creates fewer versions. Another test sustained
20,000 messages/s with `send` for 40 seconds, median 1.97 to 2.08 ms.

## Records and routing

Each call and shared statement allows one topic, 8,192 records and
16 MiB of keys, values and encoded headers. Each record must fit
`maxMessageBytes`. The publisher copies inputs.
Duplicate header names retain order. Generated
[trace headers](observability.md#what-a-trace-header-costs) may be omitted to fit.

Keys use Kafka's positive Murmur2 hash modulo the partition count, or unsigned
Murmur3 if configured. Null keys share a partition per batch.
Keyless singles rotate through partitions and group by destination. On DELETE an explicit zero-based partition overrides routing.

## Compacted topics

[Compaction](compaction.md) requires a non-null key and no partition override.
Reuse the exact key bytes. A null value deletes the key. An empty array is a value.

## Gathering messages

`send` charges payload, encoded headers and 64 bytes per record against
`bufferMemory` through completion. A full buffer readies batches and blocks
at most `maxBlock`. Never hold the last [pool connection](production.md#settings)
while waiting.

The first admission starts `linger`. Reaching `batchSize` can wake an idle
sender. Extra workers wait for linger, pressure, a hard limit or flush.
Batches can grow until taken or sealed, up to 8,192 records or 16 MiB of
charged bytes. Sends execute serially per topic. Topics can finish out of order.

`get(timeout, unit)` wraps failures in `ExecutionException`. Timing out or
cancelling a `toCompletableFuture()` stage leaves the write intact. Bound
observers yourself. Close never waits for their virtual threads.

`flush` seals and waits for previously admitted sends across topics, possibly
returning before pool recycling or observer stages finish. It can return normally
even if sends failed. Call `get()` on every receipt before committing dependent work.

`close` stops admission and drains all work.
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
