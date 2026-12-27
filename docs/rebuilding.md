# Choose retention and rebuild state

For a price list, choose `COMPACT` when [creating the topic](production.md#settings).
For example, use `val prices = Jpgmq.createTopic(pool, TopicConfig("prices", 1) { cleanupPolicy = CleanupPolicy.COMPACT })` as owner.
Publish the product ID as the key. Apply changes in partition order.
A null value is a **delete marker**. Remove that key from your map.
Cleanup eventually forgets the marker itself.

| `cleanupPolicy` | What readers can recover |
|---|---|
| `DELETE` | Every change until cleanup removes a whole [segment](cleanup.md#retention-and-monitoring), a table of consecutive writes. |
| `COMPACT` | The latest value per key, recent changes and temporary delete markers. |
| `COMPACT_DELETE` | Compacted values also expire by age **without a delete event**. A running copy can keep stale keys. |

Both compacted policies [require a key](publishing.md#records-and-routing).

## State in memory

Start empty and read from the beginning. A saved offset cannot restore a
lost map. **Give each complete copy its own stable group name**, for
example `prices-1`, `prices-2` and `prices-3`. Readers in one group divide
the partitions and could wait forever for a complete copy. After a crash
a replacement can wait until the previous reader’s lease expires. Set an
overall deadline for startup.

Use [PriceTable.kt](../examples/consumer/src/main/kotlin/example/PriceTable.kt)
for a small map of UTF-8 keys and decimal integers. Call
`priceTable(pool, prices, "prices-1")` for one snapshot. To follow
changes, run `followPrices` on a worker thread. Pass a `running` function
that returns false to stop, and a `show` function that replaces the
snapshot atomically, for example with `AtomicReference.set`. Null means
stop serving. An empty map means there are no prices.

```kotlin
import io.github.jocube.jpgmq.*
import java.sql.SQLException
import java.time.Duration
import javax.sql.DataSource

fun priceTable(pool: DataSource, prices: Topic, groupId: String): Map<String, Int> {
    var snapshot: Map<String, Int>? = null
    watchPrices(pool, prices, groupId, { snapshot == null }) { if (it != null) snapshot = it }
    return checkNotNull(snapshot)
}

fun watchPrices(
    pool: DataSource,
    prices: Topic,
    groupId: String,
    running: () -> Boolean,
    show: (Map<String, Int>?) -> Unit,
) {
    require(prices.config.cleanupPolicy == CleanupPolicy.COMPACT)
    val table = mutableMapOf<String, Int>()
    var visible = false
    fun withdraw() {
        visible = false
        show(null)
    }
    withdraw()
    try {
        Consumer(pool, ConsumerConfig(groupId)).use { reader ->
            reader.subscribe(prices, object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    withdraw()
                }

                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    withdraw()
                    table.clear()
                    reader.seekToBeginning(reader.assignment())
                }
            })
            while (running()) {
                val batch = reader.poll(Duration.ofSeconds(1))
                for (row in batch) {
                    val key = requireNotNull(row.key).decodeToString(throwOnInvalidSequence = true)
                    val value = row.value
                    if (value == null) table.remove(key) else table[key] = value.decodeToString().toInt()
                }
                reader.commit(batch)
                val ready = reader.assignment().size == prices.config.partitions && reader.isCaughtUp()
                if (!ready && visible) withdraw()
                if (ready && (!visible || batch.isNotEmpty())) {
                    show(table.toMap())
                    visible = true
                }
            }
        }
    } finally {
        show(null)
    }
}

fun followPrices(
    pool: DataSource,
    prices: Topic,
    groupId: String,
    running: () -> Boolean,
    show: (Map<String, Int>?) -> Unit,
) {
    while (running()) {
        try {
            watchPrices(pool, prices, groupId, running, show)
        } catch (error: SQLException) {
            if (error is DataLossException) throw error
            System.err.println(error)
            if (running()) Thread.sleep(1000)
        }
    }
}
```

The default loss callback calls `onPartitionsRevoked`, so either event
withdraws the map. Each SQL retry starts with an empty map and reads
from the beginning, even after expiry. Stop on `DataLossException`.
Use `running` to bound retries and investigate persistent errors.
Each assignment rebuilds every owned partition.
For large maps avoid copying all keys on each change. Synchronize updates
and readiness per partition, initialize and rewind new partitions and
withdraw each copy on revocation, loss, expiry or shutdown. Compare binary
keys by content, for example as hex strings.

## What ready means

Apply every delivery, commit it and then check `isCaughtUp(p)`. For
example, if the partition ended at 80 on startup, read through offset 79.
If cleanup has since compacted through offset 89 and the reader sees
that change, it must reach position 90. Each partition has its own
target. New writes can already be ahead of a ready snapshot.
Committing past a missed record can
make an incomplete map look ready.

`isCaughtUp()` checks all assigned compacted partitions and needs at
least one. Check the assignment size separately if you need the whole
topic. `isCaughtUp(p)` returns false for unassigned and `DELETE`
partitions. Both calls require a subscription with a compacted topic.

A pending read error or unresolved commit on **one** partition makes
both checks return false across the consumer. Handle the error and poll
again to refresh the bounds after a reset. A disconnected consumer can
miss a change of owner. Use a [commit block](consuming.md#saving-results-with-the-acknowledgement)
for database writes that must check ownership.

After `LATEST`, `seek` to an offset or `seekToEnd`, clear the map and
call `seekToBeginning` to qualify again. Allow enough `deleteRetention`
for recovery or a slow reader may repeatedly miss delete markers.

## Durable state

Start a new group at `EARLIEST` with an empty table. Keep both on restart.
The [tested reader](../src/integrationTest/kotlin/io/github/jocube/jpgmq/PriceTableTest.kt)
needs SELECT, INSERT, UPDATE and DELETE.

```sql
CREATE TABLE prices_by_key (
    part integer NOT NULL,
    k bytea NOT NULL,
    v bytea NOT NULL,
    PRIMARY KEY (part, k)
);
```

The example runs one reader for the whole table. Apply nonempty batches
in order in a [commit block](consuming.md#saving-results-with-the-acknowledgement).
Upsert by `(part, k)` or delete for null. If `poll` throws
`ExpiredMessagesException`, stop serving. The missing range (gap)
could contain a deletion.
Clear that partition and rewind **in one transaction**. Seeking past the
gap can skip earlier work and leave stale keys. Clearing separately can
leave an empty table behind an advanced position after a crash.

```kotlin
reader.seekToBeginning(gap.topicPartition) { db ->
    db.prepareStatement("DELETE FROM prices_by_key WHERE part=?").use {
        it.setInt(1, gap.topicPartition.partition)
        it.executeUpdate()
    }
}
```

On further failure keep the table offline. Reopen with the same table
and group. For several topics include topic ID in the key, updates
and the DELETE that runs on restart. Compare [saved progress](looking-inside.md#who-owns-each-partition)
with the current boundaries.

```sql
SELECT partition, position, start_target, compacted_to, first_offset,
       forgotten_to, rebuild_distance, restarts, caught_up, distance
FROM jpgmq.consumer_lag
WHERE group_name='price-table' AND topic='prices';
```

## When does compaction run?

Set these durations in whole milliseconds. Retention and maximum lag must be positive.
Minimum lag and marker retention can be zero. Minimum lag cannot exceed
maximum lag or, for `COMPACT_DELETE`, retention.

For each partition cleanup reads closed segments and keeps the newest
value or marker for each key in a separate table. We call this a fold.
`minCompactionLag` protects recent appends. `maxCompactionLag` prompts rotation even on quiet
topics. With `COMPACT_DELETE`, seven days of retention and eight segments,
a nonempty segment is due to close 7 days / (8 − 2) = 28 hours after it
opened, or sooner if `maxCompactionLag` is shorter.
To close a segment early, cleanup needs at least 10,000 pending
messages or 64 MiB of pending data. It also needs a ratio at or above
`minCleanableDirtyRatio` (0–1). The ratio is the number of pending
messages divided by that number plus the count of retained keys.
Lower ratios can rewrite keys more often.

Busy writers, full segments and check intervals can delay cleanup.
A fold targets at most 100,000 messages and 64 MiB in one partition,
but always takes a whole first row.
Each expiry step removes up to 10,000 rows. Cleanup can empty only the
oldest segment, and only after it has folded all its rows.
If two different keys in that partition have the same `key_hash` in the
latest-value table, folding stops there and the log can fill all segments.
Preserve the log and investigate before moving data.

Deleting even an unseen key leaves a marker. `deleteRetention` starts when cleanup
observes a committed group of markers. Later markers may wait another
period. A replacement supersedes the marker when folded. `COMPACT_DELETE`
can expire even a marker sooner by age from append. Clock changes affect
both waits. Cleanup never rewinds offsets.
