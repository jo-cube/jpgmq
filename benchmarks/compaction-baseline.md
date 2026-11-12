# Bounded compaction baseline

2026-11-11, PostgreSQL 18.6 Alpine 3.24, Temurin 25.0.4/JVM 25, Kotlin 2.4.21,
Gradle 9.7.1, pgJDBC 42.7.14. Apple M4/macOS ARM64, 24 GiB host; Docker Desktop
4.86.0, engine 29.7.2, Compose 5.3.1. Disposable **disk-backed** Compose volume,
fsync/synchronous_commit/full_page_writes enabled, shared_buffers 128 MB; default
autovacuum enabled, no storage/fillfactor/planner tuning, 512 MiB benchmark heap.

## Method

```sh
docker compose down --volumes
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90 postgres
./gradlew compactionBenchmark --args='10000 3' --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The task creates/drops an isolated database and uses actual Publisher/Compaction/
PartitionReader operations. One compactor/reader connection is leased sequentially;
one additional management connection observes WAL/stats and manages windows. Physical
connection creation/pool validation are excluded. Source publication and rotation are
outside compaction timings. Seal timestamps are aged explicitly in the fixture to
avoid waiting for eligibility; production eligibility uses elapsed database time.

Each of five cases has three trials on fresh topics, four logical partitions,
10,000 initial keys (8 binary bytes), 256-byte or incompressible 8,192-byte values,
and 5-byte empty encoded headers. Initial log-to-base folding warms the path and
creates the retained keyspace. A second sealed window contains either 100 spread
existing-key updates, or 5,000 records: 2,500 updates, 1,250 tombstones, 1,250 new keys.
Source input keys are unique in this measurement; within-range duplicate reduction
is covered by integration tests. All raw windows remain attached.

**Preparation** includes claim/commit, source sizing and exact-key deduplication,
candidate insertion and readiness commit. **Apply** includes control/window/frontier
locks, base replacement, F/status updates and commit. Total also includes the final
no-work eligibility check. The normal four/eight jobs consume 62/122 SQL statements
respectively; counts cover explicit prepare/create statements, not total network
round trips. Driver isolation SETs and transaction-control messages are additional;
seven explicit SQL statements
per publication. Jobs select one partition, at most 1,000 source records/8 MiB.
Keys changed per operation are in the raw CSV; values copied/deleted are not limited
by keyspace size. There is no whole-base copy.

WAL is cluster insert-LSN movement across **all** compaction phases, including
candidate/state writes, checkpoints/FPI/background activity; source appends are
excluded. Heap+index+TOAST sizes are `pg_total_relation_size`; TOAST is also reported
separately (do not add it again). The recorded run flushed/reset statistics around measured base changes, before
diagnostic plan queries. The current ordinary-role harness instead takes counter
deltas, avoiding privileged statistics reset; dead tuples remain an absolute estimate. Dead tuples are estimates; enabled
background vacuum and cache/host activity can affect results. No claim of steady-state
bloat, exact per-record WAL, worst-case latency, or production capacity is made.

## End-to-end results

Medians of three trials. Individual phase medians need not sum to median total.

| Existing -> new value bytes | Changes / jobs | Prepare ms | Apply ms | Total ms | WAL MiB | Base before -> after MiB |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 256 -> 256 | 100 / 4 | 16.220 | 9.409 | 25.636 | 0.116 | 4.66 -> 4.70 |
| 256 -> 256 | 5,000 / 8 | 114.667 | 42.097 | 156.782 | 3.872 | 4.66 -> 6.34 |
| 8,192 -> 8,192 | 100 / 4 | 16.455 | 12.303 | 28.486 | 0.968 | 84.00 -> 84.84 |
| 8,192 -> 8,192 | 5,000 / 8 | 124.967 | 204.560 | 326.662 | 64.975 | 84.00 -> 115.48 |
| 8,192 -> 256 | 5,000 / 8 | 124.756 | 76.774 | 201.540 | 4.893 | 84.00 -> 85.71 |

The 8 KiB/high-churn trials generated 35.84–65.12 MiB WAL, illustrating checkpoint/
background sensitivity of cluster-LSN measurements; the run does not attribute that
variation to a specific cause. The TOAST-heavy base contained about 82 MiB of TOAST before high churn and 112 MiB
afterwards, including obsolete storage awaiting vacuum/reuse. Replacing large old
values with small ones still generated about 4.9 MiB WAL and left physical TOAST
space allocated. There were 100 or 3,750 base deletes and 100 or 5,000 inserts;
base update/HOT-update counts were zero, as expected for delete/insert replacement.
Dead estimates were 100/3,750. These data justify keeping source/work bounds and
measuring long-run vacuum/old-value churn before choosing larger transactions.

## Ordered replay

One reader scans all four partitions from zero once per batch size with an 8 MiB
budget, including empty EOF reads. Real binary decoding/allocation and commit are
timed. Warmed corpora contain 10,000 or 11,250 retained records; tombstones count as
records. There are two SQL statements per partition read: locked replay-floor
validation plus the combined bounded data query. Driver transaction/setup messages
are additional. Public consumer ownership/commit
maintenance is not part of this throughput measurement.

Representative medians, after 100 changes:

| Value bytes | Batch | Records/s | p95 read ms |
| ---: | ---: | ---: | ---: |
| 256 | 32 | 32,833 | 1.282 |
| 256 | 256 | 161,285 | 1.746 |
| 256 | 1,024 | 239,943 | 4.570 |
| 8,192 | 32 | 16,026 | 3.407 |
| 8,192 | 256 | 30,251 | 8.940 |
| 8,192 | 1,024 | 32,546 | 30.939 |

Plans show ordered base-primary-key scans, Merge Append over raw-window offset
indexes, a bounded final sort, and indexed selected-payload lookups. The 32-record
combined queries took about 0.18–0.19 ms server-side, excluding client transfer.
Preparation uses tiny-window sequential scans or indexed/bitmap bounded source scans,
then at most 1,000 key lookups and exact-key sorting. Actual publication DELETE SQL
was rerun **after publication and rolled back**, outside all measured costs/stats.
Small deltas used the digest index; some high-churn cases chose a sequential scan of
the 11,250-row base with a hash join (about 10 ms). This is a plan diagnostic on the
resulting base, not the original apply timing or proof of large-keyspace complexity.
No planner forcing or page/HOT machinery was added for these small-case costs.

## Publishing interference and limits

Trial one also compares one producer connection publishing 64-record batches for
one second while idle with that producer appending into a newer active window during
compaction of another fixed delta. Baseline log records are folded separately before
building the concurrent delta. The compactor still uses its own connection; there
are no shared producer/compactor row locks. Both use the same topic and database
CPU/I/O/WAL. Concurrent samples are short (11–130 batches, 36–329 ms), not a controlled
capacity benchmark or a lock-wait sampler.

For 256-byte/5,000-change work, producer p95 rose from 1.250 to 1.544 ms and throughput
fell from 55,533 to 48,410 messages/s. For 8 KiB/5,000 changes, p95 rose from 6.009 to
6.595 ms, throughput from 14,691 to 13,006 messages/s. Connection and transaction
scheduling/I/O account for possible interference; deterministic tests separately
prove an open publication transaction does not block newer appends or another topic's
compactor. No JVM allocation/CPU profile, sustained churn/vacuum run, large-window
catalog scaling test, or physical-space reclamation benchmark was performed.

Raw [costs](compaction-costs.csv), [reads](compaction-reads.csv),
[interference](compaction-interference.csv), and [plans](compaction-plans.txt).
Outputs regenerate under `build/benchmarks/compaction/`. Results are dated observations; directly comparing different corpus/protocol
versions would be misleading.
