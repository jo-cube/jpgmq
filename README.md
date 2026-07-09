# jpgmq

A Kotlin library that implements durable, partitioned messaging on PostgreSQL 18+. Embed it as a dependency — no broker required. All coordination happens through the shared database using advisory locks, heartbeat rows, and partition assignments.

## When to use jpgmq

- You already run PostgreSQL and need reliable async messaging without operating a separate broker.
- Your throughput fits within PostgreSQL's capacity (thousands of messages/sec, not millions).
- You want at-least-once delivery with consumer groups, rebalancing, and offset tracking.

## When NOT to use jpgmq

- You need millions of messages/sec — use Kafka.
- You need pub/sub fan-out to many independent subscribers — jpgmq uses consumer groups with partition assignment.
- You need cross-datacenter replication — jpgmq relies on a single Postgres instance.

## Core Concepts

| Concept | Description |
|---------|-------------|
| **Topic** | A named, partitioned message stream. Backed by per-partition tables (`topic_{name}_p{n}`). |
| **Partition** | An ordered, append-only log within a topic. Messages are routed by key hash (Murmur3) or randomly when no key is provided. |
| **Offset** | A monotonically increasing sequence number per partition. Gaps are expected (rollback-safe design). |
| **Consumer group** | A set of consumers that cooperatively consume a topic. Each partition is assigned to exactly one member. |
| **Rebalance** | Automatic redistribution of partitions when members join or leave. Uses sticky round-robin assignment. |
| **Retention** | Background deletion of expired records. For compacted topics, only tombstones are expired — superseded records are removed inline during production. |
| **Watermark** | Inflight offset tracking that prevents consumers from reading uncommitted producer writes. |
| **Compaction** | Key-based deduplication. Latest value per key is retained; older values are deleted within the producer's transaction, even if some consumer groups have not read them yet. |

## Quick Start

```kotlin
import io.jpgmq.JpgmqClient
import io.jpgmq.admin.TopicConfig
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.consumer.ConsumerConfig
import io.jpgmq.producer.ProducerRecord
import org.postgresql.ds.PGSimpleDataSource

// 1. Create client (provide an unpooled DataSource — jpgmq manages its own pool)
val ds = PGSimpleDataSource().apply {
    setURL("jdbc:postgresql://localhost:5432/mydb")
    user = "myuser"
    password = "mypass"
}
val client = JpgmqClient.Builder()
    .dataSource(ds)
    .build()

// 2. Create a topic
client.admin.createTopic(TopicConfig(topicName = "orders", partitionCount = 4))

// 3. Create a consumer group
client.admin.createConsumerGroup(
    ConsumerGroupConfig(groupId = "order-processor", topicName = "orders")
)

// 4. Produce messages
val producer = client.producer()
val address = producer.produce("orders", ProducerRecord(
    key = "order-123".toByteArray(),
    value = """{"status":"created"}""".toByteArray()
))
// address.partitionNum, address.offset

// 5. Consume and commit
val consumer = client.consumer(ConsumerConfig(groupId = "order-processor", topicName = "orders"))
val records = consumer.poll()
for (record in records) {
    // process record.value, record.key, record.headers
    consumer.commit(record.partitionNum, record.offset)
}

// 6. Close resources
consumer.close()
producer.close()
client.close()
```

## Build & Test

```bash
# Unit tests (no Docker required)
./gradlew test

# Start integration test database
./scripts/test-up.sh

# Integration tests (requires running Postgres)
./gradlew integrationTest

# Unit + integration tests (requires running Postgres)
./gradlew verify

# Stop and remove test database
./scripts/test-down.sh
```

**Test database:** `jdbc:postgresql://localhost:5433/jpgmq_test` (user: `jpgmq`, pass: `jpgmq`)

## Operational Notes

- **PostgreSQL 18+** is the supported target. jpgmq does not depend on PG18-only SQL, but PG18's asynchronous I/O and partition planning improvements are a good fit for large scans, retention, and many-partition workloads.
- **Flyway manages only `pgmq_*` metadata tables.** Topic partition tables are created dynamically by `TopicAdmin` using `IF NOT EXISTS`.
- **Topics and consumer groups must be explicitly created** before use. No auto-creation.
- **Consumers hold pinned connections** for the lifetime of their advisory locks. These bypass the HikariCP pool.
- **At-least-once delivery.** Offset commits are explicit. Reprocessing after crash is expected.
- **Compacted topics keep only retained records.** Like Kafka compacted topics, older versions for a key may be removed before every consumer group has seen them.
- **Offset gaps are normal.** Sequences are incremented outside transactions; rolled-back writes leave gaps.
- **Advisory locks coordinate everything** — topic creation, consumer assignment, retention job election.
- **Retention jobs hold their own pinned connections** for class-4 advisory locks and are tied to partition ownership.
- The `DataSource` passed to the builder **must be unpooled** (e.g., `PGSimpleDataSource`). jpgmq rejects `HikariDataSource`.

## Observability

jpgmq integrates with OpenTelemetry (optional, no-op by default):

**Metrics:**
- `jpgmq.producer.latency_ms` — produce duration histogram
- `jpgmq.producer.batch_size` — records per batch
- `jpgmq.consumer.lag` — consumer lag per partition
- `jpgmq.consumer.poll_latency_ms` — poll duration
- `jpgmq.rebalance.count` — rebalance events

**Tracing:**
- `jpgmq.produce` spans (PRODUCER kind)
- `jpgmq.consume` spans (CONSUMER kind, linked to producer span via headers)
- Trace context propagated in `_otel_` prefixed header keys in the `headers` JSONB column

Enable by passing a configured `OpenTelemetry` instance to the builder:
```kotlin
JpgmqClient.Builder()
    .dataSource(ds)
    .openTelemetry(myOtel)
    .build()
```

## Limitations / Non-Goals

- Not a Kafka replacement for high-throughput workloads.
- No cross-database or cross-instance replication.
- No exactly-once semantics (at-least-once only).
- No automatic topic creation.
- No schema registry or message format enforcement.
- No REST/gRPC API — this is an embedded library.
- Single consumer group per `Consumer` instance.

## Documentation

- [Architecture](docs/architecture.md) — system design and write/read paths
- [Development Guide](docs/development.md) — repo layout, build, test, conventions
- [Agent Guide](docs/agent-guide.md) — for coding agents working in this repo
- [AGENTS.md](AGENTS.md) — detailed agent-facing reference

## License

MIT
