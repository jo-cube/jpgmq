# Rebuilding a table

Use a new group with EARLIEST and an empty table. Keep the same group and
table across restarts. This example serves a COMPACT topic named prices
from one PostgreSQL database. Create the table once as its owner and give
the reader SELECT, INSERT, UPDATE and DELETE on it.

```sql
CREATE TABLE prices_by_key (
    part integer NOT NULL,
    k bytea NOT NULL,
    v bytea NOT NULL,
    PRIMARY KEY (part, k)
);
```

Run one copy of this function. The callback can enable serving once every
partition is ready and disable it again during recovery. Use a dedicated
group. If any call fails unexpectedly, leave serving disabled, resolve
the error and reopen with the same table and group. The database keeps
the results and the saved positions together.

```kotlin
import io.github.jocube.jpgmq.*
import java.time.Duration
import javax.sql.DataSource

fun servePrices(pool: DataSource, running: () -> Boolean, ready: (Boolean) -> Unit) {
    ready(false)
    try {
        val topic = pool.connection.use { Jpgmq.openTopic(it, "prices") }
        require(topic.config.cleanupPolicy == CleanupPolicy.COMPACT)
        val config = ConsumerConfig("price-table") {
            autoOffsetReset = AutoOffsetReset.EARLIEST
        }
        Consumer(pool, config).use { reader ->
            reader.subscribe(topic)
            while (running()) {
                val batch = try {
                    reader.poll(Duration.ofSeconds(1))
                } catch (gap: ExpiredMessagesException) {
                    ready(false)
                    reader.seekToBeginning(gap.topicPartition) { db ->
                        db.prepareStatement("DELETE FROM prices_by_key WHERE part=?").use {
                            it.setInt(1, gap.topicPartition.partition)
                            it.executeUpdate()
                        }
                    }
                    continue
                }
                if (batch.isNotEmpty()) {
                    reader.commit(batch) { db ->
                        val put = "INSERT INTO prices_by_key VALUES (?,?,?) " +
                            "ON CONFLICT (part,k) DO UPDATE SET v=excluded.v"
                        val remove = "DELETE FROM prices_by_key WHERE part=? AND k=?"
                        db.prepareStatement(put).use { upsert ->
                            db.prepareStatement(remove).use { delete ->
                                for (row in batch) {
                                    val value = row.value
                                    val sql = if (value == null) delete else upsert
                                    sql.setInt(1, row.topicPartition.partition)
                                    sql.setBytes(2, requireNotNull(row.key))
                                    if (value != null) sql.setBytes(3, value)
                                    sql.executeUpdate()
                                }
                            }
                        }
                    }
                }
                ready(reader.assignment().size == topic.config.partitions && reader.isCaughtUp())
            }
        }
    } finally {
        ready(false)
    }
}
```

A null value removes the key. Apply records in order. The block runs on
your thread under the same [transaction rules](consuming.md#saving-results-with-the-acknowledgement)
for both commit and restart. Never clear the table separately from
resetting the position. A crash between them can leave old keys in a new
rebuild or empty state behind an advanced position.

## What ready means

For each partition, the consumer must have acknowledged everything it
delivered, reached the head captured at the start and passed the compacted
prefix seen by its last read. For COMPACT the table then has exactly the
state at that position. Later writes can already exist. A poll that sees
a larger compacted prefix can make readiness false again. Partitions have
independent snapshots. For COMPACT_DELETE the table contains all retained
values, but values that aged out may remain indefinitely.

A latest start, seek to an offset or seekToEnd gives up eligibility until
seekToBeginning. The latter takes new bounds and requires empty state.
When a reader misses a delete marker, poll repeats the error until a
decision. A slower reader can have to start over repeatedly or never catch
up. Check the saved positions with the following query.

```sql
SELECT partition, position, start_target, compacted_to, expired_to,
       forgotten_to, rebuild_distance, restarts, caught_up, distance
FROM jpgmq.consumer_lag
WHERE group_id='price-table' AND topic='prices';
```

The view evaluates the saved checkpoint against current floors. It cannot
see unacknowledged deliveries or locally skipped empty intervals. After an
ignored empty batch the saved position can trail a ready reader. On restart,
an age floor beyond that checkpoint requires another rebuild. Distance measures offsets to the live head.
Rebuild distance measures offsets to the larger of the original target
and current compaction boundary. Neither counts retained records.

For several topics include the topic ID in the state key, in each upsert
and in the restart DELETE. Use `row.topicPartition.topic.id` and
`row.topicPartition.partition`. The group can own a different set after
a poll or acknowledgement. During handover the old owner stops delivery
on the announced partition. The successor inherits the saved position,
initial bounds and restart count. Local readiness covers only the assigned compacted partitions,
never the whole group or the time-based topics.

## State ownership

A process-local map disappears on exit or reassignment. Its saved position
survives. Until assignment callbacks are available, use a single member for
such a group, poll to discover the assignment and seekToBeginning for
each partition with empty state on every startup. Discard the discovery
batch. A durable shared table avoids this trap. If effects can run ahead
of the saved position, compare source offsets on every write and keep
delete versions too. Never pair a newer checkpoint with older state.
