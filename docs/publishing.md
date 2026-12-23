# Publishing

Call `Jpgmq.initialize(dataSource)` to install the schema. The application owns the data source.

Use `Jpgmq.createTopic(connection, TopicConfig("events", 4))` with auto-commit
disabled. Commit to keep the topic or roll back to discard its tables.
Reopening requires an identical definition. Retention defaults to seven days.
This setting is recorded only. No cleanup runs. The server must support the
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

One call takes one topic and returns offsets in input order. The immediate
overloads wait for an independent auto-commit statement on a library thread.
Use a writable READ COMMITTED pool with auto-commit on. Configure finite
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
a batch. An explicit zero-based partition overrides both. Values may be null.
Keys, values and encoded headers together must fit 1 MiB per record. A call
can contain up to 8,192 records and 16 MiB. At most 64 immediate publishes
can run concurrently per publisher. The publisher snapshots binary inputs.

`PublicationException.outcome` distinguishes `NOT_COMMITTED` from `UNKNOWN`.
The library never retries. Retrying an uncertain write can duplicate it.
An interrupted immediate wait throws `PublishInterruptedException`. Read
`pending.get()` when present to learn the eventual result. Closing the
publisher leaves the pool open.
