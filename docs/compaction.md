# Keeping the latest value per key

Choose the cleanup policy when creating a topic. Reopening checks every
setting. Consumer.subscribe currently rejects both compacted policies.

```kotlin
val config = TopicConfig("prices", 8) {
    cleanupPolicy = CleanupPolicy.COMPACT
}
```

| Topic setting | Default | Meaning |
|---|---|---|
| cleanupPolicy | DELETE | Keep history for the retention period. COMPACT keeps the latest message per key. COMPACT_DELETE also expires latest messages by age. |
| retention | 7 days | Applies to DELETE and COMPACT_DELETE. Ignored for COMPACT. |
| minCompactionLag | zero | Minimum age since append before a log row can be compacted. |
| maxCompactionLag | 7 days | Open a new segment even for a quiet topic with data. |
| minCleanableDirtyRatio | 0.5 | Fraction of outstanding messages among those messages and retained keys needed for an early turn. |
| deleteRetention | 1 day | Keep null-valued delete markers after compaction. |

Use whole milliseconds. Retention and maximum lag must be positive.
Minimum lag and marker retention may be zero. Minimum lag cannot exceed
maximum lag, or retention for COMPACT_DELETE. The ratio includes both
endpoints from zero to one. See [publishing](publishing.md#compacted-topics)
for key routing and null values.

Run [maintenance](cleanup.md) to fold closed log rows into one latest row per
key. Each pass covers at most 100,000 messages and 64 MiB of original data
in one partition. The first whole row always fits. Larger passes can combine
more changes to a busy key before writing it once, at a cost in working
memory for distinct keys. A cancelled fold reduces the next pass, down to
one row. Successful full passes gradually raise the limit again.

An early turn needs at least 10,000 messages or 64 MiB pending and the
configured dirty ratio. Lower ratios compact more often and can rewrite
the same key more often. Higher ratios defer work until the segment age
limit. For COMPACT_DELETE the shorter of maximum lag and retention divided
by the ring size minus two controls that age. These are triggers for work.
Busy heads, full rings, lag and polling intervals can delay completion.

If cleanup falls behind, check the topic's blocked_on, blocked_since,
last_error, next_run and pass_limit. Finish long transactions, check for
clock jumps and leave room for both the log and latest table. A key identity
collision stops compaction. Preserve the log and investigate before moving
data to another topic. Never edit the floors or empty a leaf by hand.

A marker for a previously unseen key is retained too. The cleaner starts
the marker retention clock when it first observes a committed group of
markers. Markers added while that group waits can wait up to another
retention period under normal cadence. Replacement supersedes the marker
immediately when folded. COMPACT_DELETE may first remove even a marker
by age, measured from append. It emits no extra delete when a value
expires. Applications keeping their own state may still have expired keys.
A database clock change can shorten or extend a wait. Offsets never rewind.

## Inspect a topic

```sql
SELECT * FROM jpgmq.compaction WHERE topic = 'prices';
SELECT * FROM jpgmq.messages_prices ORDER BY partition, "offset";
SELECT * FROM jpgmq.messages_for_key('prices', 'apple');
SELECT * FROM jpgmq.latest_value('prices', 'apple');
```

The message view includes retained latest rows below compacted_to and all
log messages from that offset onwards. An unemptied leaf cannot duplicate
a compacted message. Both functions take text or bytea keys. latest_value
returns the highest retained offset per matching partition, including a
marker with null value_bytes. An absent key yields no row. Time-based
topics can have the same key in multiple partitions. Use value_bytes for
binary data since the text column can also be null on decoding failure.

The compaction view shows exclusive offsets compacted_to (F), forgotten_to
(H, marker expiry) and expired_to (D, age expiry). live_keys counts rows
in latest including retained markers. pending counts log messages from F
to the head. Inspect on the primary in short READ COMMITTED statements.
