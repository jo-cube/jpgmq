# Choose retention and rebuild state

Choose `cleanupPolicy` when [creating the topic](production.md#settings).

| Policy | What readers can recover |
|---|---|
| `DELETE` | All records until their [segment expires](cleanup.md#retention-and-monitoring). |
| `COMPACT` | Latest value per key, recent changes and temporary delete markers. Use this to rebuild a map. |
| `COMPACT_DELETE` | Compacted values also expire by age **without a delete event**. Your copy can keep stale keys. |

For either compacted policy [publish with a key](publishing.md#records-and-routing).
Apply changes in partition order. Remove the key for a null value.

## State in memory

Rebuild from an empty map. A saved position cannot restore lost state.
This [snapshot](../examples/consumer/src/main/kotlin/example/PriceTable.kt)
uses a dedicated group, UTF-8 keys and decimal prices. Each assignment
clears and rewinds all owned partitions.

```kotlin
fun priceTable(pool: DataSource, prices: Topic): Map<String, Int> =
    Consumer(pool, ConsumerConfig("initial-prices")).use { reader ->
        require(prices.config.cleanupPolicy == CleanupPolicy.COMPACT)
        val table = mutableMapOf<String, Int>()
        reader.subscribe(prices, object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                table.clear()
                reader.seekToBeginning(reader.assignment())
            }
        })
        do {
            val batch = reader.poll(Duration.ofSeconds(1))
            for (row in batch) {
                val key = requireNotNull(row.key).decodeToString(throwOnInvalidSequence = true)
                val value = row.value
                if (value == null) table.remove(key) else table[key] = value.decodeToString().toInt()
            }
            reader.commit(batch)
        } while (reader.assignment().size < prices.config.partitions || !reader.isCaughtUp())
        table
    }
```

Use one live reader. After a crash it may wait for the old lease.
A second reader sharing partitions can make it wait forever. Set an
overall deadline. On failure discard the map and start again.

For continuous service keep a synchronized map and readiness flag per
partition. In [callbacks](consuming.md#assignment-callbacks) initialize and
rewind new partitions. Withdraw maps on revocation, loss and shutdown.
On expiry withdraw, clear and restart the affected map. Recheck
`isCaughtUp(p)` after each commit. A flag alone cannot protect concurrent
updates. For binary keys compare contents, for example as hex strings.

## What ready means

Check `isCaughtUp(p)` after applying **every** delivery and acknowledging
it. The local position must reach both the head seen at the start and
the last observed compaction boundary. That boundary can advance. This
gives a snapshot per partition. New writes may be ahead. Committing a
later batch over missed work can falsely signal readiness.

`isCaughtUp()` requires at least one assigned compacted partition and
tests all assigned compacted partitions. The single-partition check returns
false for unassigned and `DELETE` partitions. Both reject subscriptions
without compacted topics. A pending recovery or gap can suppress readiness
even elsewhere. Poll after reset to refresh bounds. An isolated reader can
miss a takeover. Use ownership-checked commit blocks for authoritative writes.

After `LATEST`, `seek` to an offset or `seekToEnd`, clear state and use
`seekToBeginning` to qualify again. Allow enough `deleteRetention` for
recovery or a slow reader may repeatedly miss markers.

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

Apply nonempty batches in order in a [commit block](consuming.md#saving-results-with-the-acknowledgement).
Upsert by `(part, k)` or delete for null. On expiry stop serving.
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

On further failure keep serving disabled. Reopen with the same table
and group. For several topics include topic ID in the key, updates
and restart delete. Compare [saved progress](looking-inside.md#who-owns-each-partition)
with the current boundaries.

```sql
SELECT partition, position, start_target, compacted_to, first_offset,
       forgotten_to, rebuild_distance, restarts, caught_up, distance
FROM jpgmq.consumer_lag
WHERE group_name='price-table' AND topic='prices';
```

## When does compaction run?

Set whole milliseconds. Retention and maximum lag must be positive.
Minimum lag and marker retention can be zero. Minimum lag cannot exceed
maximum lag or, for `COMPACT_DELETE`, retention.

Cleanup folds closed log rows into a latest-value table. `minCompactionLag`
protects recent appends. `maxCompactionLag` prompts rotation even on quiet
topics. For `COMPACT_DELETE` the earlier of that and retention / (segments − 2)
applies. Early rotation needs 10,000 messages or 64 MiB pending and
`minCleanableDirtyRatio` (0–1). Divide pending messages by pending messages
plus retained keys. Lower ratios can rewrite keys more often.

Busy writers, full segments and check intervals can delay cleanup.
A fold targets at most 100,000 messages and 64 MiB in one partition,
but always takes a whole first row. Expiry covers up to 10,000 rows. Only the oldest fully folded segment can be emptied.
If different keys collide in storage, folding stops for that partition
and the log can fill all segments.
Preserve the log and investigate before moving data.

Deleting even an unseen key leaves a marker. `deleteRetention` starts when cleanup
observes a committed group of markers. Later markers may wait another
period. A replacement supersedes the marker when folded. `COMPACT_DELETE`
can expire even a marker sooner by age from append. Clock changes affect
both waits. Cleanup never rewinds offsets.
