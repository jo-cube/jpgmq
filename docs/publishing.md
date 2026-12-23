# Publishing

Call `Jpgmq.initialize(dataSource)` to install the schema. The application owns the data source.

Use `Jpgmq.createTopic(connection, TopicConfig("events", 4))` with auto-commit
disabled. Commit to keep the topic or roll back to discard its tables.
Reopening requires an identical definition. Retention defaults to seven days.
Publishers share [automatic cleanup](cleanup.md) by default. The server must support the
default LZ4 compression or the application must choose `Compression.OFF`.

```kotlin
Jpgmq.initialize(pool)
val topic = pool.connection.use { c ->
    c.autoCommit = false
    Jpgmq.createTopic(c, TopicConfig("events", 4)).also { c.commit() }
}
Publisher(pool).use { producer ->
    val event = PublishRecord(topic, "hello".toByteArray(), key = "user-1".toByteArray())
    val stored = producer.publish(event)
    pool.connection.use { c ->
        c.autoCommit = false
        // Save application data here.
        val provisional = producer.publish(c, listOf(event))
        c.commit()
    }
}
```

Java callers can use `Jpgmq.initialize(pool)`, `Jpgmq.createTopic(c, new TopicConfig("events", 4))`
and `new PublishRecord(topic, bytes)`. Use named settings, for example
`new PublisherConfig(o -> o.setMaxInFlightRequests(4))` or
`PublisherConfig { maxInFlightRequests = 4 }` in Kotlin.
Handle PublicationException for rejected or uncertain writes and
PublishInterruptedException for interrupted waits. The blocking flush and
close methods declare TimeoutException and InterruptedException.

One call takes one topic and returns offsets in input order. The immediate
overloads wait for an independent auto-commit statement on a library thread.
Use a writable READ COMMITTED pool with either auto-commit setting. Configure finite
pool, server statement and socket timeouts. Use the same primary, durable
storage and synchronous commits. A publisher warns once when it observes
`synchronous_commit=off`. A crash or asynchronous failover can lose such writes.

With a caller connection, the caller owns the thread, connection, transaction
and recovery. Disable auto-commit and use READ COMMITTED. The isolation check
can abort the transaction. Publish last and retain exclusive access through
return. An interrupted socket read can close your connection. Roll back on
failure. Discard provisional offsets on rollback, including to a savepoint.
For several topics use separate calls in one transaction, locking in topic id
then partition order across all calls. Otherwise PostgreSQL can abort a
deadlock victim. Two-phase commit is unsupported.

The default partition is Kafka's positive Murmur2 hash modulo the partition
count. Select `Partitioner.MURMUR3` for unsigned Murmur3. Null keys move as
a batch. On a DELETE topic an explicit zero-based partition overrides both. Values may be null.
Keys, values and encoded headers together must fit the topic's
`maxMessageBytes` (default 1 MiB, up to 4 MiB). A call can contain up to
8,192 records and 16 MiB. The publisher snapshots binary inputs. Each
immediate call starts its own worker. Size the pool for the concurrency
you want and set a finite checkout timeout. `maxBlock` applies only to
waiting for space in the send buffer. Closure before admission means
`NOT_COMMITTED`. An interrupted admission leaves no pending result.

`PublicationException.outcome` distinguishes `NOT_COMMITTED` from `UNKNOWN`.
A PostgreSQL rejection such as a confirmed query cancellation (`57014`),
a lock timeout or full disk is
`NOT_COMMITTED`. A lost reply, server termination (including transaction
timeout `25P04`), a failure reading the returned offsets or an unclear
outcome after dispatch is `UNKNOWN`. A cancelled synchronous standby wait
also gives `UNKNOWN`, even though the primary stored the write. See
[replication and timeouts](production.md). The library never retries. Retrying an uncertain write can duplicate it.
An interrupted immediate wait throws `PublishInterruptedException`. Read
`pending.get()` when present to learn the eventual result. Closing the
publisher leaves the pool open. Interruption leaves the worker running.
To bound outstanding work across repeated interrupts, count a pending
result against your application concurrency limit until it completes.
A bounded pool limits simultaneous loans, but cannot bound queued callers.
An unpooled source can open one connection per outstanding call.

## Gathering messages

```kotlin
Publisher(pool).use { producer ->
    val receipt = producer.send(event)
    val next = producer.send(event) { stored, failure ->
        if (failure != null) System.err.println(failure) else println(stored)
    }
    producer.flush()
    println(receipt.get())
    println(next.toCompletableFuture().join())
}
```

Up to `maxInFlightRequests` workers (default 2) gather sends.
Each statement uses a connection. Raise the setting for several busy
topics across a distant link when the pool has room. Only one worker
can serve a given topic at a time, preserving partition order. A ready topic can pass another topic
that is still waiting for linger. Mixing immediate publishes with sends can put
the immediate record first. A failed batch
affects only its own receipts. Inspect each receipt even after flushing.
`get()` wraps storage failures in `ExecutionException`. Cancelling a stage
does not cancel publication. Callbacks and dependent stages can run in any
order on independent virtual threads. They are application work, so closing
does not wait for them. Bound any work and outstanding observers you attach.

`PublisherConfig` defaults to a 5 ms linger from the first admission, a
16 KiB batch target, 32 MiB buffer and one minute maximum wait for space.
The charge includes payload and encoded headers plus 64 bytes per record.
This bounds admitted work including in-flight data, not exact JVM heap usage.
Reaching `batchSize` wakes an idle publisher. When a statement is already
in flight, extra workers wait for linger, a hard limit, buffer pressure or
flush. This keeps a burst together while another topic is being stored.
A batch can grow to 8,192 records or 16 MiB of charged bytes. A full buffer makes all pending batches ready
and lets them keep growing until the sender takes them. Flush and close
seal pending batches. A buffer timeout means the record was never accepted.
An interrupted admission has no pending result. Avoid holding the last
pool connection during a wait.

`flush()` waits for sends admitted before the call to have results, even if the pool
is still recycling the connection. `close()` rejects new
work, drains accepted sends and waits for active calls. Both accept a
`Duration` and default to 30 seconds. If close times out, unsent messages
fail as NOT_COMMITTED and outstanding dispatched writes without a reply
as UNKNOWN. The exception signals incomplete shutdown. Call close again
before releasing the pool. Neither timeout cancels JDBC in mid-commit.

## Inspecting messages

```sql
SELECT partition, "offset", time, key, value, headers, key_bytes, value_bytes
FROM jpgmq.messages_events ORDER BY partition, "offset";
SELECT * FROM jpgmq.messages_for_key('events', 'user-1');
SELECT * FROM jpgmq.messages_for_key('events', decode('00ff', 'hex'), 2);
```

Quote mixed-case or punctuated view names. Names over 63 bytes are shortened
to fit a final dollar sign and the topic id. Keys and values that PostgreSQL
cannot represent as UTF-8 text (including NUL) display as SQL null in the
text columns. The byte columns are authoritative. Headers are an ordered
JSON array of name and value pairs, null if absent. Repeated names are
preserved. A value is a string for UTF-8 text without NUL, otherwise an
object such as `{"hex":"00ff"}`. See the [stored format](internals/storage.md).
Lookup checks all partitions unless you supply a partition.
With key lookup disabled the function scans the log. With it enabled,
the index still has to scan prints and visibility can require heap visits.

See [consuming](consuming.md) for group starts, replay and explicit acknowledgements.

Inside a [consumer effects block](consuming.md#saving-results-with-the-acknowledgement), publish with the supplied connection. The consumer owns commit and rollback.

## Compacted topics

For either [compaction policy](compaction.md), pass a non-null key and
omit the partition on every record, including delete markers. All three
publishing paths reject a violation before admission or offset allocation.
Use the same key bytes for every update. A null value deletes the key.
An empty byte array is a value.
