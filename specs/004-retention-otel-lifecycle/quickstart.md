# Quickstart: Phase 4 Implementation

## Prerequisites

- Docker Compose running: `scripts/test-up.sh`
- Branch: `004-retention-otel-lifecycle`
- JDK 17+

## Build & Test Commands

```bash
# Unit tests only (no Docker needed)
./gradlew test

# Integration tests (requires Docker Compose)
./gradlew integrationTest

# Both
./gradlew test integrationTest

# Single test class
./gradlew integrationTest --tests "io.jpgmq.retention.RetentionJobIntegrationTest"

# Format check
./gradlew spotlessCheck
```

## Implementation Order

### Step 1: Add test dependency

Add `opentelemetry-sdk-testing` to `build.gradle.kts`:

```kotlin
testImplementation("io.opentelemetry:opentelemetry-sdk-testing:1.38.0")
```

### Step 2: RetentionJob

Create `src/main/kotlin/io/jpgmq/retention/RetentionJob.kt`:
- Advisory lock class=4 election
- Retention loop with configurable interval
- Record expiry (non-compacted vs compacted)
- Inflight GC (30s threshold, unconditional)
- Graceful cancellation with lock release

### Step 3: Instrumentation enhancements

Modify `src/main/kotlin/io/jpgmq/otel/Instrumentation.kt`:
- Add `tracer` field
- Add `startProduceSpan()` / `startConsumeSpan()`
- Add topic/group/partition attributes to all existing metrics
- Rename `rebalance_total` → `rebalance.count`

### Step 4: Producer span wrapping

Modify `src/main/kotlin/io/jpgmq/producer/ProducerImpl.kt`:
- Wrap `produce()` in `jpgmq.produce` span
- `span.makeCurrent()` BEFORE `injectTraceContext()` so trace ID propagates
- Set span attributes: topic, partition, offset
- Error handling: `setStatus(ERROR)` + `recordException()` on failure

### Step 5: Consumer span creation

Modify `src/main/kotlin/io/jpgmq/consumer/PartitionFetcher.kt`:
- Extract parent context from headers (already done — use the result)
- Create `jpgmq.consume` child span per record
- Set span attributes: topic, partition, offset, group_id
- End span after `ConsumerRecord` construction

### Step 6: Consumer lifecycle integration

Modify `src/main/kotlin/io/jpgmq/consumer/ConsumerImpl.kt`:
- Track `retentionJobs: MutableMap<Int, Job>`
- Start `RetentionJob` on partition assignment
- Cancel retention jobs on partition revocation
- Close ordering: heartbeat → retention → coordinator.leave()

### Step 7: JpgmqClient builder extension

Modify `src/main/kotlin/io/jpgmq/JpgmqClient.kt`:
- Add `retentionIntervalMs` builder parameter (default 60000)
- Pass through to ConsumerImpl

### Step 8: Integration tests

Create under `src/integrationTest/kotlin/io/jpgmq/`:
- `retention/RetentionJobIntegrationTest.kt` — expiry, tombstone, inflight GC, election
- `otel/OTelIntegrationTest.kt` — span linkage, metric recording, no-op safety
- `e2e/ProducerConsumerE2ETest.kt` — ordering guarantee across partitions
- `e2e/CompactionE2ETest.kt` — compacted visibility after inline compaction + retention
- `e2e/RebalanceE2ETest.kt` — rebalance after simulated crash
- `e2e/DistributedTracingE2ETest.kt` — trace context flows producer→consumer

## Verification Checklist

- [x] `./gradlew test` passes — 13 unit tests across InstrumentationTest, RetentionJobTest, BatchAccumulatorTest
- [x] `./gradlew integrationTest` passes — 5 retention + 4 OTel + 2 consumer shutdown + 4 E2E tests
- [x] RetentionJob acquires class-4 advisory lock — `tryAdvisoryLock(RETENTION, lockKey)` in RetentionJob.kt:54
- [x] Non-compacted retention deletes all expired records — RetentionJobIntegrationTest `retention deletes expired records`
- [x] Compacted retention deletes only tombstones — RetentionJobIntegrationTest `compacted topic retention deletes only tombstones`
- [x] Inflight GC cleans markers older than 30s — RetentionJobIntegrationTest `inflight GC cleans stale markers`
- [x] Producer spans have `jpgmq.produce` name with topic attribute — OTelIntegrationTest + InstrumentationTest
- [x] Consumer spans are children of producer spans (same trace ID) — OTelIntegrationTest + DistributedTracingE2ETest
- [x] `retention_ms = 0` is treated as no deletion — RetentionJobTest `runRetention skips when retention_ms is 0`
- [x] Consumer close() stops retention before releasing partition locks — ConsumerIntegrationTest `close releases membership and advisory locks`
- [x] No-op OTel SDK causes no errors or degradation — InstrumentationTest `noop OTel causes no errors`
