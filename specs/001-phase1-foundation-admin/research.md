# Research: Phase 1 — Foundation & Admin Bootstrap Layer

**Date**: 2026-05-01  
**Status**: Complete  
**Feature**: 001-phase1-foundation-admin

## Research Tasks

All technology choices are prescribed by the constitution and LLD. No NEEDS CLARIFICATION items exist. This document records the rationale for specific version selections and configuration patterns.

---

## 1. Kotlin + Gradle Configuration

**Decision**: Kotlin 2.0.x targeting JVM 17, Gradle 8.x with Kotlin DSL

**Rationale**:
- Kotlin 2.0 is the current stable release with K2 compiler improvements
- JVM 17 is the current LTS baseline for library consumers
- Gradle Kotlin DSL (`build.gradle.kts`) specified by constitution

**Alternatives considered**:
- Kotlin 1.9.x: Still supported but 2.0 is stable and offers better compiler performance
- JVM 21: Too new for broad library consumer compatibility; JVM 17 maximizes reach
- Maven: Rejected — constitution specifies Gradle

---

## 2. Dependency Versions

**Decision**: Use stable, well-established versions of each dependency

| Dependency | Version Range | Rationale |
|------------|--------------|-----------|
| HikariCP | 5.1.x | Latest stable; widely adopted in JVM ecosystem |
| Flyway | 10.x | Supports Postgres 17; community edition sufficient |
| JDBI 3 | 3.45.x | Accepted as dependency per LLD; Phase 1 uses raw JDBC only |
| Guava | 33.x | Provides `Hashing.murmur3_32_fixed()` used by PartitionSelector |
| SLF4J | 2.0.x | Logging facade; Logback for test runtime |
| OpenTelemetry SDK | 1.38.x | Accepted as dependency in Phase 1 build; no spans emitted |
| Kotlin Coroutines | 1.9.x | Dependency only; not exercised in Phase 1 |
| JUnit 5 | 5.11.x | Latest stable; `@Tag` support for integration test filtering |
| MockK | 1.13.x | Kotlin-native mocking for unit tests |
| PostgreSQL JDBC | 42.7.x | Supports Postgres 17 features |

**Alternatives considered**:
- Flyway 9.x: Does not support Postgres 17 natively; 10.x is the correct choice
- TestNG: Rejected — JUnit 5 is the standard for Kotlin projects
- Mockito: Less idiomatic in Kotlin; MockK provides `every { }`, `verify { }` syntax

---

## 3. Integration Test Source Set Configuration

**Decision**: Separate `integrationTest` source set in Gradle with `@Tag("integration")` filtering

**Rationale**:
- Constitution XV mandates Docker Compose (port 5433), not Testcontainers
- Separation ensures `./gradlew test` never requires Docker
- `./gradlew integrationTest` runs only `@Tag("integration")` tests
- Each integration test uses UUID-suffixed topic names for isolation

**Configuration pattern**:
```kotlin
// build.gradle.kts
sourceSets {
    create("integrationTest") {
        compileClasspath += sourceSets.main.get().output
        runtimeClasspath += sourceSets.main.get().output
    }
}

tasks.register<Test>("integrationTest") {
    testClassesDirs = sourceSets["integrationTest"].output.classesDirs
    classpath = sourceSets["integrationTest"].runtimeClasspath
    useJUnitPlatform { includeTags("integration") }
}
```

**Alternatives considered**:
- Single source set with tag filtering only: Less clear separation; unit tests could accidentally depend on infra classes
- Testcontainers: Explicitly prohibited by constitution XV
- Separate Gradle module for tests: Over-engineering for a single library project

---

## 4. DataSource Handling & HikariDataSource Detection

**Decision**: Require raw/unpooled `javax.sql.DataSource` (e.g., `PGSimpleDataSource`). Reject `HikariDataSource` at build time.

**Rationale**:
- Spec clarification (2026-05-01): Pinned connections must bypass the pool
- If user passes pre-pooled DataSource, pinned connections would actually come from that pool, defeating the purpose
- Detection: Check `if (dataSource is HikariDataSource)` at builder validation time
- Library creates its own internal HikariCP pool wrapping the raw DataSource

**Detection approach**:
```kotlin
require(dataSource !is HikariDataSource) {
    "JpgmqClient requires a raw (unpooled) DataSource. " +
    "Do not pass HikariDataSource — the library manages its own pool internally."
}
```

**Alternatives considered**:
- Accept any DataSource and attempt unwrapping: Fragile; no standard unwrap protocol
- Document but don't enforce: Too error-prone; silent failures if user passes pooled DS

---

## 5. Topic DDL Pattern

**Decision**: All topic DDL uses `IF NOT EXISTS` within a blocking advisory lock scope

**Rationale**:
- Constitution V mandates blocking locks (`pg_advisory_lock`, never `pg_try_advisory_lock`)
- Constitution IV mandates no topic DDL in Flyway
- LLD §4 shows the exact pattern: lock → DDL → metadata insert → unlock
- Idempotency is achieved via `IF NOT EXISTS` (tables, sequences, indexes) and `ON CONFLICT DO NOTHING` (metadata)

**DDL sequence per topic creation**:
1. Acquire `pg_advisory_lock(1, hash(topicName))` — blocks concurrent callers
2. `CREATE TABLE IF NOT EXISTS topic_{name} (...) PARTITION BY LIST (partition_num)`
3. For each partition 0..N-1:
   - `CREATE TABLE IF NOT EXISTS topic_{name}_pN PARTITION OF topic_{name} FOR VALUES IN (N)`
   - `CREATE SEQUENCE IF NOT EXISTS topic_{name}_pN_offset_seq`
   - `CREATE INDEX IF NOT EXISTS ... USING BRIN (offset)`
   - If compacted: `CREATE INDEX IF NOT EXISTS ... (key)`
4. `INSERT INTO pgmq_topics ... ON CONFLICT (topic_name) DO NOTHING`
5. Release advisory lock

**Alternatives considered**:
- `pg_try_advisory_lock` with retry: Explicitly prohibited by constitution V
- Single DDL script per topic stored as template: Over-engineering; raw `Statement.execute()` is clear enough

---

## 6. Consumer Group Offset Initialization

**Decision**: Read sequence metadata (`last_value`, `is_called`) per LLD §4

**Rationale**:
- Constitution IX mandates `is_called` awareness
- For unused sequences (fresh partitions): `committed_offset = last_value - 1` (typically 0)
- For used sequences: `committed_offset = last_value`
- This ensures first record produced after group creation is visible to `LATEST` groups

**Query**:
```sql
SELECT last_value, is_called FROM topic_{name}_p{n}_offset_seq
```

**Alternatives considered**:
- Use `currval()`: Fails if `nextval()` hasn't been called in this session
- Query max(offset) from partition table: Slower; doesn't account for sequence gaps correctly

---

## 7. createTopic / createConsumerGroup Return Types

**Decision**: Sealed result types — `Created` or `AlreadyExists(existingConfig)`

**Rationale**:
- Spec FR-003 and FR-007 specify sealed results
- Clarification (2026-05-01) confirms: no exception on duplicate, return result with existing config
- Allows caller to inspect whether they created or encountered existing

**Design**:
```kotlin
sealed class TopicCreateResult {
    data class Created(val config: TopicConfig) : TopicCreateResult()
    data class AlreadyExists(val existingConfig: TopicConfig) : TopicCreateResult()
}

sealed class ConsumerGroupCreateResult {
    data class Created(val config: ConsumerGroupConfig) : ConsumerGroupCreateResult()
    data class AlreadyExists(val existingConfig: ConsumerGroupConfig) : ConsumerGroupCreateResult()
}
```

**Alternatives considered**:
- Return Boolean (created or not): Loses information about existing config
- Throw on duplicate: Spec explicitly rejects this — idempotency should be silent

---

## 8. Gradle Integration Test Scripts

**Decision**: `scripts/test-up.sh` and `scripts/test-down.sh` manage Docker Compose lifecycle

**Rationale**:
- Constitution XV specifies these exact script names
- `test-up.sh`: starts compose, waits for Postgres health check
- `test-down.sh`: stops and removes containers
- Postgres exposed on port 5433 with DB `jpgmq_test`, user `jpgmq`, password `jpgmq`

**Docker Compose configuration**:
- Image: `postgres:17-alpine`
- Health check: `pg_isready -U jpgmq`
- Initialization: create `jpgmq_test` database

**Alternatives considered**:
- Testcontainers: Explicitly prohibited
- Embedded Postgres (zonkyio): Non-standard; doesn't represent production behavior
- Manual Docker commands in CI: Fragile; Docker Compose is reproducible

---

## Summary of Resolved Decisions

All technical decisions for Phase 1 are resolved. No NEEDS CLARIFICATION items remain. The implementation can proceed directly to Phase 1 design artifacts.
