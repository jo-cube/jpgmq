# Quickstart: jpgmq Phase 1 — Foundation & Admin

## Prerequisites

- JDK 17+
- Docker & Docker Compose (for integration tests)
- PostgreSQL 17 database (for application use)

## Add Dependency

```kotlin
// build.gradle.kts
dependencies {
    implementation("io.jpgmq:jpgmq:0.1.0")
}
```

## Basic Usage

### 1. Create a Client

```kotlin
import io.jpgmq.JpgmqClient
import org.postgresql.ds.PGSimpleDataSource

// Create a raw (unpooled) DataSource — required
val dataSource = PGSimpleDataSource().apply {
    serverNames = arrayOf("localhost")
    portNumbers = intArrayOf(5432)
    databaseName = "myapp"
    user = "myuser"
    password = "mypassword"
}

// Build the client (applies migrations automatically)
val client = JpgmqClient.Builder()
    .dataSource(dataSource)
    .maxPoolSize(10)     // optional, default: 10
    .build()
```

On first startup, `build()` applies Flyway migrations to create `pgmq_*` metadata tables. Subsequent calls are no-ops (idempotent).

### 2. Create a Topic

```kotlin
import io.jpgmq.admin.TopicConfig
import io.jpgmq.admin.TopicCreateResult

val result = client.admin.createTopic(
    TopicConfig(
        topicName = "order_events",   // must match [a-z0-9_]+
        partitionCount = 4,           // 1..256
        compacted = false,
        retentionMs = 86_400_000L     // 24 hours, or null for infinite
    )
)

when (result) {
    is TopicCreateResult.Created -> println("Topic created: ${result.config.topicName}")
    is TopicCreateResult.AlreadyExists -> println("Topic already exists with: ${result.existingConfig}")
}
```

Topic creation is **idempotent** and **concurrent-safe**:
- Multiple calls with the same name return `AlreadyExists` (first call's config wins)
- Concurrent calls from different instances serialize via advisory locks

### 3. Create a Consumer Group

```kotlin
import io.jpgmq.admin.ConsumerGroupConfig
import io.jpgmq.admin.InitialOffset
import io.jpgmq.admin.ConsumerGroupCreateResult

val groupResult = client.admin.createConsumerGroup(
    ConsumerGroupConfig(
        groupId = "order_processor",
        topicName = "order_events",          // must exist
        initialOffset = InitialOffset.LATEST, // or EARLIEST
        rebalanceDelayMs = 500
    )
)

when (groupResult) {
    is ConsumerGroupCreateResult.Created -> println("Group created")
    is ConsumerGroupCreateResult.AlreadyExists -> println("Group already exists")
}
```

**LATEST**: Consumers only see records produced *after* group creation.  
**EARLIEST**: Consumers see all records from the beginning (offset -1).

### 4. Shutdown

```kotlin
client.close() // Releases all connections and shuts down pool
```

## Important Rules

1. **Topics and consumer groups must be explicitly created** — there is no auto-creation on first produce/consume.
2. **DataSource must be raw (unpooled)** — do NOT pass `HikariDataSource`. The library creates its own internal pool.
3. **Topic names** must match `[a-z0-9_]+` (lowercase alphanumeric and underscores only).
4. **First call wins** — if a topic already exists, `createTopic()` preserves the original config.

## Running Tests

### Unit Tests (no Docker required)

```bash
./gradlew test
```

### Integration Tests (Docker required)

```bash
# Start PostgreSQL 17 Alpine on port 5433
./scripts/test-up.sh

# Run integration tests
./gradlew integrationTest

# Stop PostgreSQL
./scripts/test-down.sh
```

### Test Database Connection

- Host: `localhost`
- Port: `5433`
- Database: `jpgmq_test`
- User: `jpgmq`
- Password: `jpgmq`
- JDBC URL: `jdbc:postgresql://localhost:5433/jpgmq_test`

## What Phase 1 Does NOT Include

- Producer / Consumer operations (Phase 2+)
- Rebalance coordination (Phase 3+)
- Retention jobs (Phase 4+)
- OpenTelemetry spans/metrics (Phase 5+)

These are future phases. Phase 1 provides only the foundation: client bootstrap, connection management, and admin operations.
