# Research: Retention, OTel, Lifecycle & E2E Validation

**Phase 0 output** | **Date**: 2026-05-17

## Existing Codebase Analysis

### What already exists (Phases 1–3)

| Component | Status | Key Notes |
|-----------|--------|-----------|
| `AdvisoryLocks.kt` | Complete | Class constants 1–4 defined, including `RETENTION = 4`. `retentionKey()` helper exists. Extension functions `advisoryLock()`, `tryAdvisoryLock()`, `releaseAdvisoryLock()` all present. |
| `Instrumentation.kt` | Partial | Producer metrics (latency, batch_size) and consumer metrics (lag, poll_latency, rebalance_total) all emit. Trace context inject/extract works. **Missing**: tracer (no spans created yet), retention metrics, attribute enrichment (topic/group/partition tags) on producer metrics. |
| `ProducerImpl.kt` | Complete | Trace context injected into headers via `injectTraceContext()`. Metrics recorded. **Missing**: OTel span wrapping (no `jpgmq.produce` span created). |
| `PartitionFetcher.kt` | Complete | Calls `extractTraceContext()` but discards the result (line 76: "for child spans — future use"). Strips `_otel_` headers before ConsumerRecord. **Missing**: Consumer child span creation. |
| `ConsumerImpl.kt` | Complete | Full poll/commit/close lifecycle. **Missing**: RetentionJob start per assigned partition, retention job stop on revocation/close. |
| `RetentionJob` package | Does not exist | No `retention/` package in source tree. LLD §9 has full specification. |
| `JpgmqClient.kt` | Complete | Builder with `dataSource`, `openTelemetry`, `coroutineScope`. **Missing**: `retentionIntervalMs` builder parameter. |
| E2E test directory | Does not exist | No `e2e/` package under integrationTest. |

### Gap Analysis

| Gap ID | Component | What's Missing | LLD Reference | Spec FR |
|--------|-----------|---------------|---------------|---------|
| G-1 | `retention/RetentionJob.kt` | Entire file: retention loop, record expiry SQL, tombstone-only expiry, inflight GC | §9 | FR-001 through FR-007, FR-020 |
| G-2 | `ConsumerImpl.kt` | Start RetentionJob per assigned partition; stop on revocation/close | §7, §9 | FR-001, FR-006 |
| G-3 | `Instrumentation.kt` | Tracer field; `createProduceSpan()` / `endSpan()`; `createConsumeSpan()` with parent context; attribute enrichment on existing metrics | §10 | FR-008 through FR-014 |
| G-4 | `ProducerImpl.kt` | Wrap produce/produceBatch in `jpgmq.produce` span | §10 | FR-013 |
| G-5 | `PartitionFetcher.kt` | Create `jpgmq.consume` child span linked to extracted producer context | §10 | FR-014 |
| G-6 | `JpgmqClient.kt` | `retentionIntervalMs` builder parameter (default 60000) | §11 | FR-007 |
| G-7 | `ConsumerImpl.close()` | Ensure membership deletion, lock release, retention stop, connection close — all in correct order | §7 | FR-016 |
| G-8 | Test: E2E suite | ProducerConsumerE2ETest, CompactionE2ETest, RebalanceE2ETest, DistributedTracingE2ETest | §12 | SC-001 through SC-008 |
| G-9 | Test: RetentionJob integration | Retention expiry, tombstone, inflight GC, election uniqueness | §12 | SC-003, SC-004 |
| G-10 | Test: OTel integration | Span linkage, metric recording, no-op safety | §12 | SC-005, SC-006 |

### Metric Attribute Alignment

The LLD specifies metric attributes that are partially missing from the current implementation:

| Metric | Current Attributes | Required Attributes | Gap |
|--------|-------------------|-------------------|-----|
| `jpgmq.producer.latency_ms` | None | `topic` | Add topic attr |
| `jpgmq.producer.batch_size` | None | `topic` | Add topic attr |
| `jpgmq.consumer.lag` | `group_id`, `topic`, `partition` | `group_id`, `topic`, `partition` | Complete ✓ |
| `jpgmq.consumer.poll_latency_ms` | None | `topic`, `group_id`, `partition` | Add all attrs |
| `jpgmq.rebalance.count` (currently named `rebalance_total`) | None | `topic`, `group_id` | Add attrs, rename metric |

**Decision**: The metric name `jpgmq.consumer.rebalance_total` should be renamed to `jpgmq.rebalance.count` per LLD §10. This is a breaking change for anyone already consuming this metric (unlikely — Phase 3 was just completed).

### OTel Span Design

Per spec clarifications:

**Producer span (`jpgmq.produce`)**:
- Start: Entry to `produce()` or batch flush trigger
- End: After DB INSERT commit (success) or rollback (failure)
- Attributes: `jpgmq.topic`, `jpgmq.partition`, `jpgmq.offset`
- Status: OK on commit, ERROR on exception
- Context injected into headers via existing `injectTraceContext()` — this must happen *within* the span so the span's trace ID is propagated

**Consumer span (`jpgmq.consume`)**:
- Start: When `poll()` extracts record from DB result set
- End: When `ConsumerRecord` is returned to caller (i.e., before return from `fetch()`)
- Parent: Extracted from `_otel_traceparent`/`_otel_tracestate` in record headers
- Attributes: `jpgmq.topic`, `jpgmq.partition`, `jpgmq.offset`, `jpgmq.group_id`
- One span per record (not per poll batch)

### RetentionJob Design

Per LLD §9:

```
RetentionJob(topicName, partitionNum, topicConfig, conn, scope) {
    // Acquire lock: pg_try_advisory_lock(RETENTION, retentionKey)
    // If not acquired → exit (another consumer owns this partition's retention)
    // Loop: delay(intervalMs) → runRetention() → cleanupInflight()
    // On cancellation: release lock
}
```

Key design decisions:
1. **Election on start**: `pg_try_advisory_lock` (non-blocking). If lock held, silently return — another consumer already runs retention for this partition.
2. **Pinned connection**: RetentionJob uses the consumer's pinned connection for the partition. This means the advisory lock is automatically released if the connection drops.
3. **First pass delay**: The first retention pass fires after one full interval, not immediately. This prevents a burst of DELETEs on consumer startup.
4. **Inflight GC is unconditional**: Always runs, even when `retention_ms` is null/0.
5. **retention_ms = 0 treated as null**: No record deletion. (FR-020)

### Lifecycle Ordering (Consumer Close)

ConsumerImpl.close() must:
1. Cancel heartbeat job
2. Cancel all retention job coroutines
3. Call coordinator.leave() (deletes membership, releases partition locks)
4. Close pinned connections (fetcher.close() for each)

Note: Step 3 (coordinator.leave()) handles partition lock release and fetcher cleanup internally via RebalanceCoordinator. RetentionJob cancellation (step 2) must happen BEFORE coordinator.leave() because the retention coroutine uses the pinned connection that leave() will close.

### OTel SDK Testing Dependency

For span/metric assertions in tests, we need `opentelemetry-sdk-testing`:
```kotlin
testImplementation("io.opentelemetry:opentelemetry-sdk-testing:1.38.0")
```
This provides `InMemorySpanExporter` and `InMemoryMetricReader` for asserting emitted spans and metrics without a real collector.

Already in build.gradle.kts? Let me check — no, it's not present. Must be added.

### Open Questions — Resolved

All questions from the spec clarification session are resolved. No NEEDS CLARIFICATION items remain.

## Risk Assessment

| Risk | Impact | Mitigation |
|------|--------|------------|
| RetentionJob + PartitionFetcher sharing the same pinned connection may cause contention (both issue SQL on same connection) | Medium — could block fetches during DELETE | Both run on coroutine dispatchers; retention runs on `delay()` interval so overlap is brief. In v1, accept this; document that retention SQL runs on the fetch connection. |
| Span-per-record in high-throughput scenarios generates many short spans | Low — OTel batching handles this; no-op SDK avoids overhead entirely | Document that callers should configure OTel sampling for high-volume topics. |
| Metric rename (`rebalance_total` → `rebalance.count`) is a breaking change | Very Low — Phase 3 just shipped, no external consumers | Rename in this phase; note in changelog. |
| `retention_ms = 0` edge case could be misinterpreted as "delete immediately" | Medium — data loss if mishandled | Explicitly treat 0 as null (no deletion) per FR-020. Unit test for this case. |

## Conclusion

No blockers. All gaps are well-defined and map cleanly to LLD specifications. The implementation can proceed directly to Phase 1 design (contracts and data model).
