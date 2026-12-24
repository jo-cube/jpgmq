# Keeping the latest value per key

Choose `cleanupPolicy` at topic creation. Reopening checks every setting.

| Policy | What remains | Use for |
|---|---|---|
| `DELETE` | All records until their segment ages out | Replay within a time window |
| `COMPACT` | The latest value per key plus recent changes and temporary delete markers | [Rebuilding a map or table](rebuilding.md) |
| `COMPACT_DELETE` | Compacted values also expire by age | A bounded history where silent age expiry of retained values is acceptable |

`retention` applies only to age expiry. `minCompactionLag` protects recent
appends. `maxCompactionLag` prompts a segment turn even on quiet topics.
`deleteRetention` controls how long the cleaner preserves delete markers.
See [defaults and settings](production.md#settings).

Use whole milliseconds. Retention and maximum lag must be positive.
Minimum lag and marker retention may be zero. Minimum lag cannot exceed
maximum lag, or retention for COMPACT_DELETE. The dirty ratio accepts values
from zero through one. See [publishing](publishing.md#compacted-topics)
for key routing and null values.

[Cleanup](cleanup.md#sharing-a-busy-pool) folds closed log rows into the
latest table, combining repeated changes to a key in each pass. A pass
covers at most 100,000 messages and 64 MiB in one partition. Expiry has
a separate limit of up to 10,000 rows.

An early turn needs at least 10,000 messages or 64 MiB pending and the
configured `minCleanableDirtyRatio`. Divide pending messages by the sum of
pending messages and retained keys. Lower ratios compact more often and can rewrite
the same key more often. Higher ratios need more pending messages before
the next early turn. For COMPACT_DELETE the age trigger is the shorter of
maxCompactionLag and retention / (segments − 2). These are triggers for work.
Busy heads, full rings, lag and polling intervals can delay completion.

Allow space for closed and open log segments, the latest table, indexes
and old row versions. Every replacement updates an indexed offset. Physical
space can grow much faster than the key count if autovacuum falls behind.
Check long-running transactions and vacuum progress before tuning cleanup.
Look for dead tuples and recent vacuums on the relevant latest table.

```sql
SELECT t.name, s.relname, s.n_live_tup, s.n_dead_tup, s.last_autovacuum,
       pg_size_pretty(pg_total_relation_size(s.relid)) AS total_size
FROM jpgmq.topics t
JOIN pg_stat_user_tables s ON s.schemaname = 'jpgmq' AND s.relname = 'latest_' || t.id
WHERE t.name = 'prices';
```

If [cleanup falls behind](cleanup.md#retention-and-monitoring), inspect
`jpgmq.cleanup` and the topic’s `pass_limit`. Finish long transactions, check for
clock jumps and leave room for both the log and latest table. A key identity
collision stops folding that partition and can eventually fill the ring. Preserve the log and investigate before moving
data to another topic. Never edit the floors or empty a leaf by hand.

A marker for a previously unseen key is retained too. The cleaner starts
the marker retention clock when it first observes a committed group of
markers. Markers added while that group waits can wait up to another
retention period under normal cadence. Replacement supersedes the marker
immediately when folded. COMPACT_DELETE may first remove even a marker
by age, measured from append. It emits no extra delete when a value
expires. Applications keeping their own state may still have expired keys.
A database clock change can shorten or extend a wait. Offsets never rewind.

## Watch a topic

```sql
SELECT * FROM jpgmq.compaction WHERE topic = 'prices';
```

The view shows the exclusive offsets compacted_to (F) and forgotten_to (H,
marker expiry). live_keys counts the retained keys including delete markers.
pending counts log messages from F to the head. Age expiry (D) is first_offset
in jpgmq.partitions. To find a value, a key or an offset see
[looking inside](looking-inside.md).
