# Rebuilding state from a compacted topic

Choose `COMPACT` when the state must match the last retained value of each
key. Apply updates in partition order. A null value removes the key.
`COMPACT_DELETE` can expire a value without sending a deletion, leaving
extra keys in an application copy.

## State in memory

A saved position cannot restore a lost map. This [snapshot](../examples/consumer/src/main/kotlin/example/PriceTable.kt)
uses one reader in a dedicated group, UTF-8 keys and decimal prices.
Each assignment clears the map and rewinds every partition the reader owns.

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

After a crash the reader waits for the old lease to expire and replays
all partitions. One-second polls let it back off while waiting. A second
live reader sharing the partitions makes it wait forever. Set the overall
deadline in your application. On failure discard the map and start again.

For continuous service across processes, keep a map and readiness flag per
partition. In [assignment callbacks](consuming.md#assignment-callbacks) rewind
and initialize only the new partitions. Withdraw maps on revocation, loss
and shutdown. On `ExpiredMessagesException` withdraw the affected map,
clear it and restart that partition. After each commit check `isCaughtUp(p)`
again. Synchronize readers with updates. A flag alone cannot protect a map.
For arbitrary bytes use a key with content equality, such as a hex string.

## What ready means

A partition qualifies once every delivery is acknowledged and the local
position has reached both the initial head and the last observed compaction
boundary. A later read can raise that boundary. This proves a snapshot per
partition if every saved delivery was applied. A plain commit of a
later batch, even an empty one, can make a reader appear ready with
missing state. Writes can already be ahead, and an isolated member can miss a
takeover until its next membership check. Use fenced database writes for
authoritative decisions.

A latest start, `seek` to an offset or `seekToEnd` forfeits eligibility
until `seekToBeginning`. That restart requires empty state. A slow reader
can repeatedly miss deletion markers and never catch up. Size
[marker retention](compaction.md) for your recovery time.

## Durable state

Use a shared PostgreSQL table when you need fast restarts, several workers
or durable effects. Start a new group at EARLIEST with an empty table.
Keep both across restarts. The [tested reader](../src/integrationTest/kotlin/io/github/jocube/jpgmq/PriceTableTest.kt)
uses one consumer and this table for the `prices` topic.

```sql
CREATE TABLE prices_by_key (
    part integer NOT NULL,
    k bytea NOT NULL,
    v bytea NOT NULL,
    PRIMARY KEY (part, k)
);
```

Grant the reader SELECT, INSERT, UPDATE and DELETE. Apply nonempty batches
in order in a [commit block](consuming.md#saving-results-with-the-acknowledgement).
Upsert each non-null value by `(part, k)` and delete the row for a null value.
On a gap stop serving and clear the affected partition in the same transaction
that resets its position. Do not seek over the gap to preserve the
table. This can both skip earlier unprocessed records and leave a stale
value for a forgotten delete marker.

```kotlin
reader.seekToBeginning(gap.topicPartition) { db ->
    db.prepareStatement("DELETE FROM prices_by_key WHERE part=?").use {
        it.setInt(1, gap.topicPartition.partition)
        it.executeUpdate()
    }
}
```

A crash between separate transactions could otherwise leave an empty table
behind an advanced position. On another failure keep serving disabled.
Reopen with the same table and group. For several topics include topic ID
in the primary key, updates and restart delete.

```sql
SELECT partition, position, start_target, compacted_to, first_offset,
       forgotten_to, rebuild_distance, restarts, caught_up, distance
FROM jpgmq.consumer_lag
WHERE group_name='price-table' AND topic='prices';
```

The view compares **saved** positions with current boundaries. It cannot
see unsaved deliveries or locally skipped gaps. An ignored empty batch can
leave the saved position behind a ready reader. `distance` measures offsets
to the live head. `rebuild_distance` measures offsets to the larger of the
initial target and current compaction boundary. Neither counts records.
