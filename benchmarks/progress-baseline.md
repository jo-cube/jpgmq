# Durable consumer progress costs

Measured 2026-11-11 by `GroupProgressIntegrationTest` during a clean build on
PostgreSQL 18.6 Alpine 3.24, using the repository's tmpfs Docker Compose environment.
JDK 25.0.4, Gradle 9.7.1, Kotlin 2.4.21, pgJDBC 42.7.14; Apple M4/macOS ARM64,
24 GiB host RAM, Docker Desktop 4.86.0/engine 29.7.2/Compose 5.3.1.

Reproduce with `docker compose up -d --wait --wait-timeout 90` followed by
`./gradlew integrationTest --tests jpgmq.GroupProgressIntegrationTest`.
Always clean up with `docker compose down --volumes`. Tests create/drop isolated
databases; the diagnostic writes `build/progress/costs.txt`.

One group/member, 1,000 logical partitions, 30-second leases. Two records per
partition are seeded through `Publisher` before measurement. Operations use the
actual fenced progress API with one connection and transaction each. Times include
JDBC preparation, validation, transfer, and Kotlin work, excluding connection
establishment and commit. SQL counts exclude implicit BEGIN/COMMIT. These are
single-call diagnostics, not a throughput benchmark or latency percentiles.

| Operation | SQL statements | Elapsed ms |
| --- | ---: | ---: |
| initialize 1000 | 4 | 9.64 |
| read 1000 | 1 | 1.68 |
| advance 1000 | 5 | 8.59 |
| repeat 1000 | 4 | 5.69 |
| repeat initialization | 3 | 4.11 |
| advance one | 5 | 3.19 |

An advancing commit uses two ownership-validation statements, one ordered progress
lock statement, one fresh committed-end snapshot, and one bulk UPDATE. Repeated
commits skip the UPDATE; repeated initialization also skips initialization writes.
Counts do not grow per partition. Arrays carry partition IDs/offsets in batches,
and every JDBC array is freed. Changed progress touches only an unindexed column,
so updates are eligible for PostgreSQL HOT optimization when page space permits.
No indexes, timestamps, extra progress identities, or generation copies were added.

Controlled concurrency tests show that different partitions/groups can progress
while another progress transaction remains open. Same-partition requests serialize;
reconciliation waits for the shared group ownership lock. No long-run lock-wait or
WAL profiling was performed. Existing publishing, reading, and coordination
baseline artifacts are unchanged; producer and reader hot paths were not modified.

The point-update plan below validates index use for one valid cursor advance. The
test validates ownership first and rolls the diagnostic transaction back. It selects
one assignment through `group_assignments_pkey`; the full fenced call includes the
other protocol statements listed above. Planning/execution figures exclude JDBC
transfer and commit, and must not be compared directly with complete call times.

```text
Update on group_assignments a  (cost=0.29..8.33 rows=0 width=0) (actual time=0.072..0.072 rows=0.00 loops=1)
  Buffers: shared hit=19
  ->  Nested Loop  (cost=0.29..8.33 rows=1 width=50) (actual time=0.019..0.019 rows=1.00 loops=1)
        Buffers: shared hit=3
        ->  Function Scan on requested  (cost=0.01..0.01 rows=1 width=48) (actual time=0.012..0.013 rows=1.00 loops=1)
        ->  Index Scan using group_assignments_pkey on group_assignments a  (cost=0.28..8.30 rows=1 width=18) (actual time=0.006..0.006 rows=1.00 loops=1)
              Index Cond: ((group_id = '2'::bigint) AND (partition_id = requested.partition_id))
              Filter: (next_offset IS DISTINCT FROM requested.next_offset)
              Index Searches: 1
              Buffers: shared hit=3
Planning:
  Buffers: shared hit=34
Planning Time: 0.075 ms
Execution Time: 0.108 ms
```
