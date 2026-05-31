# Contract: WatermarkTracker Interface

**Package**: `io.jpgmq.watermark`  
**Type**: Kotlin class (public API)

## WatermarkTracker.kt

```kotlin
package io.jpgmq.watermark

import io.jpgmq.connection.ConnectionManager

/**
 * Computes the highest offset safe to read (watermark) for a partition.
 *
 * The watermark is the boundary between "safe to read" and "potentially
 * uncommitted" offsets. Consumers must never read past this value.
 *
 * Algorithm:
 *   - If inflight offsets exist for (topic, partition):
 *     watermark = MIN(inflight.offset) - 1
 *   - If no inflight offsets exist:
 *     watermark = sequence last_value when is_called=true, otherwise last_value - 1
 *
 * Edge cases:
 *   - Empty partition (never produced to): returns sequence initial value
 *   - Stale inflight (crashed producer): blocks reads until GC (30s+ worst case ~90s)
 *   - Concurrent producers: each registers independent inflight markers;
 *     watermark reflects the lowest uncommitted offset across all producers
 *
 * Thread safety: Safe to call from any thread/coroutine.
 * Connection: Accepts a java.sql.Connection parameter — designed to run
 *   on the consumer's pinned connection (but also works with pooled connections
 *   for testing/watermark queries outside consumer context).
 */
class WatermarkTracker(private val connectionManager: ConnectionManager) {

    /**
     * Compute the safe watermark for a specific partition.
     *
     * @param conn The JDBC connection to execute the query on.
     *             In production: consumer's pinned connection.
     *             In tests: any valid connection.
     * @param topicName The topic to query.
     * @param partitionNum The partition within the topic.
     * @return The highest offset safe to read (inclusive). Consumers should
     *         query records with offset > committed_offset AND offset <= watermark.
     *
     * SQL executed (single query):
     *   SELECT COALESCE(
     *     (SELECT MIN(offset) - 1 FROM pgmq_inflight_offsets
     *      WHERE topic_name = ? AND partition_num = ?),
 *     (SELECT CASE WHEN is_called THEN last_value ELSE last_value - 1 END
 *      FROM topic_{name}_p{N}_offset_seq)
     *   )
     */
    fun safeWatermark(conn: java.sql.Connection, topicName: String, partitionNum: Int): Long = TODO()
}
```

---

## Invariants

1. `safeWatermark()` NEVER returns a value >= any uncommitted inflight offset for that partition.
2. When no inflight entries exist, the watermark equals the sequence `last_value` if the sequence has been used, or `last_value - 1` if unused.
3. The query is atomic (single SQL statement with COALESCE) — no TOCTOU race between checking inflight and reading sequence.
4. A stale inflight entry (producer crash) conservatively blocks reads. This is the correct safety behavior — false negatives (blocking valid reads temporarily) are preferred over false positives (exposing uncommitted data).
