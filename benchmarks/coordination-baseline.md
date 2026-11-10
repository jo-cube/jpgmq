# Consumer-group coordination costs

Measured 2026-11-11 by `ConsumerGroupsIntegrationTest` during a clean build, using
PostgreSQL 18.6 Alpine 3.24 in the repository's tmpfs Compose environment, JDK
25.0.4, Kotlin 2.4.21, Gradle 9.7.1, and pgJDBC 42.7.14. Host: Apple M4, 24 GiB
RAM, macOS ARM64; Docker Desktop 4.86.0, engine 29.7.2, Compose 5.3.1.

Reproduce with `docker compose up -d --wait --wait-timeout 90`, then
`./gradlew integrationTest --tests jpgmq.ConsumerGroupsIntegrationTest`.
Clean up with `docker compose down --volumes`, including after failure.
The test creates/drops isolated databases and writes
`build/coordination/costs.txt`. No additional benchmark framework is involved.

One group with 10,000 logical partitions, 30-second leases, initially zero members.
First join assigns all partitions; second join transfers 5,000; leave transfers
5,000 back. Each operation uses one connection/transaction. Times include JDBC
preparation, transfer, Kotlin assignment/validation work, and transaction-local
configuration, but exclude connection establishment and commit. SQL counts are
explicit JDBC statements, excluding implicit BEGIN/COMMIT. These are single-call
diagnostics, not throughput measurements or stable latency percentiles.

| Operation | SQL statements | Elapsed ms |
| --- | ---: | ---: |
| first join | 6 | 117.0 |
| second join | 6 | 61.6 |
| unchanged reconcile | 4 | 11.7 |
| heartbeat | 1 | 2.6 |
| validate 5000 partitions | 2 | 7.1 |
| leave | 6 | 50.7 |

Heartbeat locks only its member row, uses fresh server time after the lock, and
renews only live leases. It does not acquire the group coordination row lock.
Validation takes a shared group lock; independent validations can proceed together.
Rebalance takes an exclusive `FOR NO KEY UPDATE` lock on that group's row and
serializes with other rebalances and validations for the same group. Controlled
integration tests observe these waits through `pg_blocking_pids`, while heartbeats
and unrelated groups continue. No aggregate lock-wait-rate profiling was performed.

Assignments are loaded in O(P); the deterministic algorithm is O(P + M log M).
Only changed partitions are updated, in one `unnest`-based statement. An unchanged
reconcile still scans that group's assignments; its O(P) cost should inform future
reconciliation frequency. There is no connection or background thread per partition.

The heartbeat plan below uses member/group primary or unique indexes, with expiry
checked above the materialized lock node. No expiry index is created: updating the
lease does not require updating an indexed column. The partial member-assignment
index supports member-removal FK checks. Query bounds and lock order are covered by
the integration suite; this plan is a warm-cache diagnostic, not a capacity model.

```text
Update on group_members m  (cost=16.57..24.63 rows=1 width=70) (actual time=0.075..0.076 rows=1.00 loops=1)
  Buffers: shared hit=18
  CTE locked
    ->  LockRows  (cost=0.15..8.18 rows=1 width=38) (actual time=0.020..0.020 rows=1.00 loops=1)
          Buffers: shared hit=3
          ->  Index Scan using group_members_pkey on group_members  (cost=0.15..8.17 rows=1 width=38) (actual time=0.005..0.005 rows=1.00 loops=1)
                Index Cond: ((group_id = '2'::bigint) AND (member_id = 'f4fb6138-640b-4b0e-8adc-b372425270f6'::uuid))
                Index Searches: 1
                Buffers: shared hit=2
  CTE bounded
    ->  Nested Loop  (cost=0.15..8.23 rows=1 width=72) (actual time=0.031..0.032 rows=1.00 loops=1)
          Buffers: shared hit=5
          ->  CTE Scan on locked  (cost=0.00..0.02 rows=1 width=32) (actual time=0.021..0.021 rows=1.00 loops=1)
                Storage: Memory  Maximum Storage: 17kB
                Buffers: shared hit=3
          ->  Index Scan using consumer_groups_id_topic_id_key on consumer_groups g  (cost=0.15..8.17 rows=1 width=16) (actual time=0.004..0.004 rows=1.00 loops=1)
                Index Cond: (id = locked.group_id)
                Index Searches: 1
                Buffers: shared hit=2
  ->  Nested Loop  (cost=0.15..8.22 rows=1 width=70) (actual time=0.038..0.039 rows=1.00 loops=1)
        Buffers: shared hit=7
        ->  CTE Scan on bounded  (cost=0.00..0.03 rows=1 width=88) (actual time=0.035..0.035 rows=1.00 loops=1)
              Filter: (lease_until > clock_timestamp())
              Storage: Memory  Maximum Storage: 17kB
              Buffers: shared hit=5
        ->  Index Scan using group_members_pkey on group_members m  (cost=0.15..8.17 rows=1 width=30) (actual time=0.002..0.002 rows=1.00 loops=1)
              Index Cond: ((group_id = bounded.group_id) AND (member_id = bounded.member_id))
              Index Searches: 1
              Buffers: shared hit=2
Planning:
  Buffers: shared hit=374
Planning Time: 0.679 ms
Execution Time: 0.142 ms
```
