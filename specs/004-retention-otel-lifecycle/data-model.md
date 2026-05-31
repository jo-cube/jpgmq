# Data Model: Phase 4 Changes

**No new database tables or migrations.** Phase 4 operates entirely on existing schema objects.

## Existing Tables Used

### `pgmq_inflight_offsets` (created by V1)

```sql
CREATE TABLE pgmq_inflight_offsets (
    topic_name      TEXT        NOT NULL,
    partition_num   SMALLINT    NOT NULL,
    "offset"        BIGINT      NOT NULL,
    producer_id     TEXT        NOT NULL,
    acquired_at     TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (topic_name, partition_num, "offset")
);
```

**Phase 4 usage**: RetentionJob deletes stale rows where `acquired_at < now() - interval '30 seconds'`.

### `pgmq_topics` (created by V1)

```sql
CREATE TABLE pgmq_topics (
    topic_name    TEXT PRIMARY KEY,
    partition_count INT     NOT NULL,
    retention_ms   BIGINT,
    compacted      BOOLEAN NOT NULL DEFAULT FALSE,
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

**Phase 4 usage**: `RetentionJob` reads `retention_ms` and `compacted` to decide deletion strategy.

### Partition tables: `topic_{name}_p{n}` (created dynamically by TopicAdmin)

```sql
CREATE TABLE topic_{name}_p{n} (
    partition_num SMALLINT NOT NULL,
    "offset"      BIGINT NOT NULL,
    key           BYTEA,
    value         BYTEA,
    headers       JSONB,
    produced_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
```

**Phase 4 usage**:
- Non-compacted retention: `DELETE FROM topic_{name}_p{n} WHERE produced_at < now() - interval '? ms'`
- Compacted retention: `DELETE FROM topic_{name}_p{n} WHERE value IS NULL AND produced_at < now() - interval '? ms'`

## SQL Statements (RetentionJob)

### Record Expiry — Non-Compacted

```sql
DELETE FROM topic_{name}_p{n}
WHERE produced_at < now() - make_interval(secs => :retention_seconds)
```

### Record Expiry — Compacted (tombstones only)

```sql
DELETE FROM topic_{name}_p{n}
WHERE value IS NULL
  AND produced_at < now() - make_interval(secs => :retention_seconds)
```

### Inflight GC

```sql
DELETE FROM pgmq_inflight_offsets
WHERE topic_name = :topic_name
  AND partition_num = :partition_num
  AND acquired_at < now() - interval '30 seconds'
```

## OTel Header Storage (Existing)

Trace context is stored in the `headers` JSONB column of partition tables:

```json
{
  "_otel_traceparent": "00-<traceId>-<spanId>-01",
  "_otel_tracestate": "..."
}
```

**Phase 4 usage**: `PartitionFetcher.fetch()` extracts these headers to create consumer child spans, then strips `_otel_` prefix keys before building `ConsumerRecord`.

## Advisory Lock Keys (Existing)

| Class | Usage | Phase |
|-------|-------|-------|
| 1 | Topic DDL | Phase 1 |
| 2 | Consumer partition assignment | Phase 3 |
| 3 | Rebalance coordinator election | Phase 3 |
| 4 | Retention job election | Phase 4 (NEW usage) |

The `AdvisoryLocks.retentionKey(topicName, partitionNum)` helper already exists from Phase 3. Phase 4 is the first phase to actually acquire class-4 locks.

## No Flyway Migrations

Phase 4 adds no new metadata tables. All required tables exist from V1 and V2 migrations.
