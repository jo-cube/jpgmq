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
