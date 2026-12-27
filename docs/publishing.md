# Publishing

Share a `Publisher` across threads. Use `Jpgmq.openTopic(pool, "orders")`
for an existing topic. The pool forms of `openTopic` and `createTopic`
commit before returning and accept the same `requestTimeout` as `initialize`.
With your own connection and auto-commit off, commit before sharing the
topic. Roll back on failure.

| Call | Result |
|---|---|
| `publish(record)` or `publish(records)` | Wait for one atomic write. Get partitions and offsets in input order. |
| `publish(connection, records)` | Work in your transaction. Offsets remain provisional until commit. |
| `send(record)` | Queue for batching. Keep the `SendFuture`. |

## Publish with application data

Insert the order and publish last, on the **same connection**. Here
`orders` is the topic and the table has an integer primary key.
Include the [example’s](../examples/consumer/src/main/kotlin/example/Main.kt)
helper and imports (`java.sql.Connection` and `javax.sql.DataSource`) when copying the Kotlin call.

```kotlin
private fun <T> DataSource.transaction(work: (Connection) -> T): T = connection.use { db ->
    db.autoCommit = false
    try {
        work(db).also { db.commit() }
    } catch (failure: Throwable) {
        try { db.rollback() } catch (rollback: Throwable) { failure.addSuppressed(rollback) }
        throw failure
    }
}
```

```kotlin
pool.transaction { db ->
    db.createStatement().use { it.executeUpdate("INSERT INTO orders VALUES (1)") }
    publisher.publish(db, listOf(PublishRecord(orders, "created".toByteArray())))
}
```

In [Java](../examples/consumer/src/main/java/example/Dispatch.java) use plain JDBC.

```java
public static void createOrder(DataSource pool, Publisher publisher, Topic orders) throws SQLException {
    try (var db = pool.getConnection()) {
        db.setAutoCommit(false);
        try (var statement = db.createStatement()) {
            statement.executeUpdate("INSERT INTO orders VALUES (1)");
            publisher.publish(db, java.util.List.of(new PublishRecord(orders, "created".getBytes(UTF_8))));
            db.commit();
        } catch (SQLException | RuntimeException | Error failure) {
            try { db.rollback(); } catch (Throwable rollback) { failure.addSuppressed(rollback); }
            throw failure;
        }
    }
}
```

Use READ COMMITTED and exclusive access. You own cancellation, timeouts and
recovery. An interrupted socket read can close the connection. Discard offsets
rolled back to a savepoint. Locks last until commit or rollback. Across calls
lock in topic ID then partition order to avoid deadlocks. Two-phase commit
is unsupported. In a [consumer block](consuming.md#saving-results-with-the-acknowledgement)
only call `publish(db, records)`. The consumer handles commit and rollback.

## Records and routing

Keep each call and shared statement to one topic, at most 8,192 records
and 16 MiB of keys, values and encoded headers. Each record must fit
`maxMessageBytes`. Keep inputs stable during the call. The publisher copies them. Repeated headers keep
their order. [Trace headers](observability.md#what-a-trace-header-costs)
can be omitted to fit.

Reuse identical key bytes. Routing uses Kafka’s positive Murmur2 or the
configured unsigned Murmur3 modulo partition count. On `DELETE` a zero-based
partition overrides routing. Null keys share a partition per batch.
Keyless singles rotate and group by destination. [Compacted topics](rebuilding.md)
require a key and forbid overrides. A null value deletes. Empty bytes are a value.

## Gathering messages

Use `send` across keys. Submit records before waiting. To preserve order,
wait for the receipt before a later `publish`. Immediate calls to the same
publisher and partition may share a statement until checkout, without
linger. Failures give each caller a separate exception with the same cause.
See [pool limits and exceptions](production.md).

Budget payload, encoded headers and 64 bytes per send against `bufferMemory`
through completion. A full buffer readies batches and blocks up to `maxBlock`.
The first admission starts `linger`. Only an idle sender wakes early at
`batchSize`. Extra workers wait for linger, pressure, a hard limit or flush.
Batches grow until taken or sealed, subject to the record and byte limits
above including the extra charge. Sends run serially per topic. Topics can finish out of order.

Call `get()` on every receipt before dependent work. `ExecutionException`
wraps failure. A timed wait or cancelling a `toCompletableFuture()` stage
leaves the write intact. `flush` seals and waits for prior sends across
topics, even failed ones. Pool recycling and observer stages can finish later.
`close` stops admission and drains work without waiting for observers.
A close timeout fails unsent work as `NOT_COMMITTED` and dispatched writes
without replies as `UNKNOWN`. [Retry close](production.md#timeouts-and-shutdown).

## When publication fails

Inspect `PublicationException.outcome`. jpgmq never retries a publication.

- `NOT_COMMITTED` includes invalid input, checkout failure and confirmed
  server rejection including cancellation (`57014`). Roll back caller
  transactions and correct the cause.
- `UNKNOWN` includes lost replies, server termination, decoding failures and
  cancelled [standby waits](production.md#crash-and-failover). The message
  may be stored. Retry with the same event ID in the key or a header and
  let readers ignore repeats. An empty lookup proves nothing while the
  first write may still finish. In your own transaction, use a unique
  order ID. The row and message commit together. Publish only when the
  insert succeeds.
- `PublishInterruptedException.pending` is null before admission. Otherwise
  count the continuing write against your concurrency limit and wait for
  that future to preserve order.
