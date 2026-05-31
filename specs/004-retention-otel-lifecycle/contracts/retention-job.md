# Contract: RetentionJob

**Package**: `io.jpgmq.retention`  
**Type**: Internal class (not part of public API — started by ConsumerImpl)

## Signature

```kotlin
package io.jpgmq.retention

import io.jpgmq.admin.TopicConfig
import io.jpgmq.internal.AdvisoryLockClass
import io.jpgmq.internal.AdvisoryLocks
import io.jpgmq.internal.Naming
import io.jpgmq.internal.tryAdvisoryLock
import io.jpgmq.internal.releaseAdvisoryLock
import io.jpgmq.otel.Instrumentation
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.delay
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import org.slf4j.LoggerFactory
import java.sql.Connection

/**
 * Background retention job for a single partition.
 *
 * Started by the consumer assigned to this partition. Uses a class-4
 * advisory lock for election — only one instance runs per partition
 * across all consumers.
 *
 * Responsibilities:
 *   1. Delete expired records (non-compacted: all; compacted: tombstones only)
 *   2. Clean up abandoned inflight markers (unconditional, 30s threshold)
 *
 * Lifecycle:
 *   - start() attempts to acquire the advisory lock (non-blocking).
 *     If not acquired, returns null (another instance owns this partition).
 *   - The returned Job can be cancelled to stop the retention loop.
 *   - Cancellation releases the advisory lock via finally block.
 *
 * @param topicName The topic name.
 * @param partitionNum The partition number.
 * @param topicConfig Topic configuration (retention_ms, compacted).
 * @param connectionManager Used to acquire a raw pinned connection for the retention lock.
 * @param intervalMs Retention loop interval in milliseconds (default: 60000).
 * @param scope CoroutineScope for launching the background loop.
 */
class RetentionJob(
    private val topicName: String,
    private val partitionNum: Int,
    private val topicConfig: TopicConfig,
    private val pinnedConn: Connection,
    private val intervalMs: Long = 60_000L,
    private val scope: CoroutineScope
) {
    /**
     * Attempt to start the retention job.
     *
     * @return A coroutine Job if the lock was acquired, or null if another
     *         instance already owns retention for this partition.
     */
    fun start(): Job?

    // Internal — not part of contract surface
    // private fun runRetention(conn: Connection)
    // private fun cleanupInflight(conn: Connection)
}
```

## Behavioral Contract

### Lock Acquisition
- Uses `pg_try_advisory_lock(4, retentionKey(topicName, partitionNum))` — non-blocking.
- If lock not acquired: `start()` returns `null` silently (no error, no log at WARN+).
- If lock acquired: launches coroutine loop and returns the `Job`.

### Retention Loop
- First pass fires AFTER one full `intervalMs` delay (not immediately).
- Loop: `delay(intervalMs)` → `runRetention()` → `cleanupInflight()`.
- Loop continues while `isActive` (coroutine not cancelled) and connection is open.

### Record Expiry (`runRetention`)
- If `topicConfig.retentionMs` is null or 0: no record deletion occurs.
- Non-compacted topics: DELETE all records with `produced_at < now() - interval`.
- Compacted topics: DELETE only tombstones (`value IS NULL`) with `produced_at < now() - interval`.
- SQL targets the partition table: `topic_{name}_p{n}`.

### Inflight GC (`cleanupInflight`)
- Always runs, regardless of `retentionMs` value.
- Deletes from `pgmq_inflight_offsets` WHERE `topic_name = ?` AND `partition_num = ?` AND `acquired_at < now() - interval '30 seconds'`.
- The 30-second threshold is hardcoded (not configurable).

### Cancellation / Shutdown
- On coroutine cancellation: `finally` block releases the advisory lock via `releaseAdvisoryLock(RETENTION, key)`.
- If the pinned connection is already closed (e.g., crash), the unlock call fails silently.

### Error Handling
- SQL exceptions during retention/GC are caught and logged at WARN level.
- The loop continues after errors (does not abort on transient failures).
- Connection failure (detected via `isClosed` check or SQLException) stops the loop.
