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
