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

Create `orders(id int PRIMARY KEY)` in your application schema.
Use a `DataSource` named `pool`, a `Publisher` and an open `Topic`
named `orders`. Insert the order and publish last, on the **same
connection**. Replace 1 with a unique order number.

In Kotlin import `io.github.jocube.jpgmq.*`, `java.sql.Connection` and
`javax.sql.DataSource`. Use this transaction helper.

```kotlin
internal fun <T> DataSource.transaction(work: (Connection) -> T): T = connection.use { db ->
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
    val inserted = db.createStatement().use {
        it.executeUpdate("INSERT INTO orders VALUES (1) ON CONFLICT (id) DO NOTHING")
    }
    if (inserted == 1) {
        publisher.publish(db, listOf(PublishRecord(orders, "created".toByteArray())))
    }
}
```

In [Java](../examples/consumer/src/main/java/example/Dispatch.java)
import `io.github.jocube.jpgmq.*`, `java.sql.SQLException` and
`javax.sql.DataSource`. Add `import static java.nio.charset.StandardCharsets.UTF_8;`
and put the method inside your class.

```java
public static void createOrder(DataSource pool, Publisher publisher, Topic orders) throws SQLException {
    try (var db = pool.getConnection()) {
        db.setAutoCommit(false);
        try (var statement = db.createStatement()) {
            int inserted = statement.executeUpdate("INSERT INTO orders VALUES (1) ON CONFLICT (id) DO NOTHING");
            if (inserted == 1) {
                publisher.publish(db, java.util.List.of(new PublishRecord(orders, "created".getBytes(UTF_8))));
            }
            db.commit();
        } catch (SQLException | RuntimeException | Error failure) {
            try { db.rollback(); } catch (Throwable rollback) { failure.addSuppressed(rollback); }
            throw failure;
        }
    }
}
```

Use READ COMMITTED and keep the connection to yourself until the
transaction ends. You control timeouts, cancellation and recovery.
Interrupting a socket read can close the connection. Discard offsets
rolled back to a savepoint. Locks last until commit or rollback. When
making several calls, take locks in topic ID order and then partition
order to avoid deadlocks. For example, if the orders topic has the lower
ID, publish the order event first and its product price second. Two-phase commit is unsupported.

Inside a [consumer commit block](consuming.md#saving-results-with-the-acknowledgement)
use `publish(db, records)` directly. The consumer owns that transaction.

### If your commit loses its reply

A failed `db.commit()` can throw an ordinary `SQLException` without a
jpgmq outcome. Even a successful rollback afterwards cannot tell you
whether the order committed. Close the connection. Retry the **whole
transaction** on a fresh connection with the **same unique order number**.

Both samples publish only on a new insert. If you store more than the ID,
check that an existing order matches the request. Every writer must insert
the order and event together and keep the unique row through retries. A SELECT that finds nothing while
the original commit is in flight cannot settle the question.

## Records and routing

Give each call records from one topic. Each call and each shared SQL
statement can hold up to 8,192 records and 16 MiB of keys, values and
encoded headers. Each record must fit `maxMessageBytes`. The publisher
copies inputs, so leave them unchanged during the call. Repeated headers
keep their order. [Trace headers](observability.md#what-a-trace-header-costs)
can be omitted to fit.

Reuse identical key bytes. Routing uses Kafka’s positive Murmur2 or the
configured unsigned Murmur3 modulo partition count. On `DELETE` a zero-based
partition number overrides routing. Unrouted null keys in a batch share
a partition. Single keyless writes rotate across partitions and the
publisher groups them by destination. [Compacted topics](rebuilding.md)
require a key and forbid overrides. On those topics a null value deletes
the key. Empty bytes are a value.

## Gathering messages

To batch writes across keys, call `send` for several records before
waiting. Keep each returned `SendFuture` as a receipt. The publisher
writes one batch at a time per topic. Different topics can finish out
of order. If a later `publish` must follow a `send`, wait for the receipt
first. An immediate `publish` does not wait for queued sends.

- `bufferMemory` counts payload, encoded headers and 64 extra bytes per
  send until completion. If space runs out, the publisher makes batches
  ready to write and `send` waits up to `maxBlock` for space.
- The first record starts the batch’s `linger` timer. Reaching `batchSize`
  lets a worker start early if no send is running. If one is running,
  another worker can start on a different topic when the timer expires,
  the buffer fills, a batch reaches its limit or you call `flush()`.
- `batchSize` is a target. A batch can grow until a worker takes it or
  the publisher seals it against further additions. The 8,192-record
  and 16 MiB limits still apply, including the extra charge for sends.

Call `get()` on **every** receipt before dependent work. `ExecutionException`
wraps failures. Timing out while waiting or cancelling a stage from
`toCompletableFuture()` leaves the write running. `flush()` seals batches
and waits for all prior sends across topics, including failed sends.
A worker can still be returning a connection or running completion callbacks.

`close` stops accepting new work and drains prior work without waiting for
callbacks. A close timeout fails unsent work as `NOT_COMMITTED` and
dispatched writes without replies as `UNKNOWN`. [Retry close](production.md#timeouts-and-shutdown).

Immediate calls on the same publisher and partition can share one SQL
statement until the worker gets a connection. They never wait for
`linger`. If the statement fails, each caller gets its own exception
with the same cause. See [pool limits and exceptions](production.md#size-the-pool).

## When publication fails

Inspect `PublicationException.outcome`. jpgmq never retries a publication.

- `NOT_COMMITTED` includes invalid input, checkout failure and confirmed
  server rejection including cancellation (`57014`). Roll back caller
  transactions and correct the cause.
- `UNKNOWN` includes lost replies, server termination, decoding failures and
  cancelled [standby waits](production.md#crash-and-failover). The message
  may be stored. Retry with the same event ID in the value or a header so
  readers can ignore repeats. Changing the key can change the partition. An empty lookup proves nothing while the
  first write may still finish. For caller transactions follow the
  [unique order number procedure](#if-your-commit-loses-its-reply).
- After interruption check `PublishInterruptedException.pending`. Null
  means the publisher had not accepted the write. Otherwise it can still
  finish. Count it against your concurrency limit and wait for the future
  to preserve order.
