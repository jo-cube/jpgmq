# Agent Guide

Guide for coding agents working in the jpgmq repository.

## Source of Truth (in priority order)

1. **Current code and tests** — always authoritative
2. **AGENTS.md** — agent-facing summary of invariants and conventions
3. **docs/architecture.md** — maintained architecture overview
4. **docs/development.md** — local development workflow

If code conflicts with design docs, the code is correct. Update documentation if you confirm a divergence.

## Invariants You Must Preserve

These are non-negotiable implementation properties. Breaking them causes data loss or correctness bugs:

1. **Topic DDL is NOT Flyway-managed.** Only `pgmq_*` metadata tables use Flyway. Topic tables are created dynamically by `TopicAdmin` with `IF NOT EXISTS`, serialized by a blocking topic advisory lock.

2. **Consumers hold pinned connections** for the lifetime of their partition advisory locks. These come from the raw `DataSource`, NOT HikariCP. Never return them to a pool.

3. **`nextval` is called outside the transaction** (intentionally). Offset gaps from rollbacks are expected and correct. Do not "fix" this.

4. **Inflight watermark ordering:**
   - INSERT into `pgmq_inflight_offsets` with auto-commit (immediately visible) BEFORE the main transaction.
   - DELETE of inflight marker happens INSIDE the main transaction (disappears atomically on commit).
   - On rollback: stale marker remains until GC (eligible after 30s).

5. **Consumers never read past `MIN(inflight offset) - 1`.** This prevents reading uncommitted writes.

6. **Offset commits are monotonically non-decreasing.** Committing offset <= current is a silent no-op. Do not add validation or errors for this case.

7. **Stale member deletion never self-evicts.** The DELETE always excludes the current member's `member_id`.

8. **OTel trace context** uses `_otel_` prefix keys in the `headers` JSONB column. User-provided headers with this prefix are rejected at `ProducerRecord` construction.

9. **Inline compaction** (DELETE of superseded records) happens inside the producer's transaction. The retention job handles only tombstone expiry for compacted topics.
   Compacted topics may remove older versions before every consumer group has read them; this is intentional Kafka-like compacted-log behavior.

10. **Topic creation uses blocking `pg_advisory_lock`**, not `pg_try_advisory_lock`. Concurrent callers wait.

11. **Rebalance delay** (`rebalance_delay_ms`, default 500ms) exists to batch concurrent joiners. Do not remove.

12. **BatchAccumulator.close()** is graceful — stops accepting, flushes remaining, waits for completion. Do not make it abrupt.

## Common Mistakes to Avoid

| Mistake | Why it's wrong |
|---------|---------------|
| Putting topic DDL into Flyway migrations | Topics are dynamic; Flyway is for metadata only |
| Returning consumer connections to HikariCP | Releases the advisory lock, losing partition ownership |
| "Fixing" offset gaps by removing out-of-transaction `nextval` | Gaps are intentional; ensures sequence increments survive rollbacks |
| Adding auto-creation of topics/groups | Explicit creation is a design choice, not a missing feature |
| Using `pg_try_advisory_lock` for topic creation | Must be blocking to ensure serialization |
| Adding Mockito | The project uses MockK exclusively |
| Adding JDBI or ORM abstractions for SQL | Raw JDBC is used deliberately throughout this library |
| Modifying header keys starting with `_otel_` | Reserved for trace context propagation |

## Safe Change Workflow

1. **Read before writing.** Understand the component you're changing by reading its implementation AND its tests.
2. **Check AGENTS.md invariants** before making structural changes.
3. **Run unit tests** after every change: `./gradlew test`
4. **Run integration tests** for anything touching DB interactions: `./gradlew integrationTest`
5. **Verify idempotency** of any DDL changes (`IF NOT EXISTS`).
6. **Don't introduce new patterns** (new annotation styles, new frameworks, new test libraries) without explicit approval.

## Test Expectations

Before submitting any change:

- [ ] `./gradlew test` passes (all unit tests)
- [ ] `./gradlew integrationTest` passes (if DB-related changes)
- [ ] No new test files use JUnit directly — use Kotlin test with JUnit 5 assertions
- [ ] Integration tests create topics with UUID suffixes to avoid state bleed
- [ ] New public API methods have corresponding test coverage

## When to Ask Instead of Guessing

Ask the user when:

- You're unsure whether a behavior is intentional or a bug (especially around offset gaps, watermarks, or advisory lock usage).
- A change would affect the inflight watermark pattern or consumer connection lifecycle.
- You need to add a new advisory lock class or change lock semantics.
- A design doc contradicts the code and you can't determine which is correct from tests alone.
- You're considering adding a new external dependency.
- A migration would affect existing data in `pgmq_*` tables.
- You're not sure whether something is a "topic DDL" change or a "metadata" change.
