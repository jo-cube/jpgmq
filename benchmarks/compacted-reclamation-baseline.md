# Compacted-window reclamation baseline

2026-11-11, PostgreSQL 18.6 Alpine 3.24, Temurin 25.0.4/JVM 25, Kotlin 2.4.21,
Gradle 9.7.1, pgJDBC 42.7.14. Apple M4/macOS ARM64, 24 GiB host; Docker Desktop
4.86.0, engine 29.7.2, Compose 5.3.1. Disposable disk-backed Compose volume;
fsync/synchronous_commit/full_page_writes enabled, shared_buffers 128 MB, default
autovacuum enabled. No planner, compression, fillfactor, or HOT tuning; 512 MiB JVM heap.

## Reproduce and interpret

```sh
docker compose down --volumes
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90 postgres
./gradlew compactedReclamationBenchmark --args='1 3' --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The task creates/drops a fresh database for each case/trial. Each sealed window
contains 8,192 real publications over 4,096 keys (two versions per key), plus one
never-updated live key in the first window. Keys are 8 bytes, values 256 or 8,192
incompressible bytes, headers 5 bytes. The final window's latest versions for 512
keys are tombstones. Rotation and actual bounded compaction complete before timing
reclamation. Seal timestamps are aged explicitly to avoid waiting. Every replay
pass checks exactly **4,097 retained records**, including tombstones and the old live
record; every replay floor is verified zero after cleanup.

Three trials cover 4/12 sealed windows and 4/64 logical partitions. This is repeated
whole-keyspace churn, not a low-change workload. Bounded job boundaries differ:
4-partition inputs span multiple jobs and can replace the same key more than once;
64-partition inputs deduplicate both versions within one job. Consequently base and
candidate churn differ; do not interpret their sizes as a general partition-count
optimization. The earlier [compaction baseline](compaction-baseline.md) separately
covers small increments and full preparation/publication costs.

One fixed connection is leased for compaction/publishing/reading; a second monitors
statistics and manages windows. Timed maintenance uses the ordinary DataSource and
borrows **two additional unpooled connections** per window, sequential window calls.
Thus maintenance latency includes connection establishment, eligibility, commits,
catalog inspection, concurrent detach, physical DROP, and completion metadata. A
production pool can remove acquisition costs; these are not isolated DDL timings.
No connection/thread is created per logical partition.

Reported data bytes sum raw child and base heap/index/TOAST relation sizes; metadata
is reported separately. Sizes reflect allocated PostgreSQL relation files, not Docker
image/volume shrinkage or only live tuples. WAL is cluster insert-LSN movement across
maintenance, including possible background/FPI work. Base deletes are sampled after
flushing existing compaction statistics and remain unchanged during reclamation.
Autovacuum stays enabled; dead-tuple estimates/timing can vary. Explicit base VACUUM
is measured **after** the before/after read comparison and separately from cleanup.

## Physical reclamation

Medians of three trials. Per-window p50/p95 columns are medians of each trial's
percentiles. Data and metadata quantities include obsolete MVCC/index/TOAST storage.

| Logical partitions | Sealed windows | Value bytes | Data before -> after MiB | Metadata MiB | Total cleanup ms | Window p50 / p95 ms | Cleanup WAL KiB |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 4 | 4 | 256 | 25.87 -> 13.15 | 3.89 | 62.067 | 15.049 / 15.756 | 65.2 |
| 4 | 12 | 256 | 76.83 -> 38.42 | 11.24 | 187.001 | 15.319 / 17.757 | 188.2 |
| 4 | 4 | 8,192 | 537.98 -> 269.05 | 3.89 | 79.666 | 18.290 / 20.130 | 181.9 |
| 64 | 12 | 256 | 57.55 -> 19.45 | 5.66 | 177.278 | 14.602 / 15.845 | 188.3 |

Each case returns to **one active physical partition**, from 5 or 13 children,
independently of logical partition count. Four 8 KiB windows reclaim about **268.92
MiB**, and the 12-window/256-byte cases about **38 MiB**, immediately through DROP.
Base deletion counts do not advance; records are not individually deleted from logs.
Removal lowers managed data allocation by 49–66% in these deliberately churn-heavy
fixtures. No replay floor or group cursor is advanced by reclamation.

Window identities remain: 5/13 metadata rows; sealed ends remain 16/48 rows for four
logical partitions and 768 for 64. One job/controller and one frontier per logical
partition remain; candidate live rows stay bounded to the current/last job. Metadata
allocation does **not** shrink during window cleanup. Its 3.9–11.2 MiB includes churn
from prior candidate/controller replacements, not millions of live lifecycle rows.
Normal vacuum/reuse still matters for that metadata and for the base. Live historical
boundary metadata grows O(windows × logical partitions); no metadata archival policy
is introduced here.

The base still retains prior replacement versions/TOAST allocation. Post-cleanup
ordinary VACUUM/ANALYZE took median 8.6/14.6 ms for the small-value/four-partition cases,
and **348 ms / 174 MiB WAL** for the 8 KiB churn case, versus about 80 ms / 182 KiB WAL
for removing its raw partitions. VACUUM did not materially shrink these base files;
it makes dead space reusable. The 64-partition case had already-vacuumed dead estimates
and much smaller diagnostic vacuum WAL. These are short runs with enabled autovacuum,
not a vacuum scheduling/steady-state bloat model. Source DROP requires no log vacuum;
substantial base/TOAST vacuum cost belongs to compaction's preceding replacements.

## Ordered replay and SQL plans

Read throughput scans the same finite 4,097-record corpus repeatedly from zero,
including EOF queries, for at least one second per batch/phase. Actual decoding and
allocation are timed, using one leased connection and an 8 MiB byte budget. There are
two explicit SQL statements per partition read (floor validation plus combined query),
with driver/transaction protocol messages additional. Batches 32, 256, and 1,024 are
recorded; 64-partition corpora have only 64–65 records per partition, so larger count
limits do not increase their nonempty batch size. Before/after phases warm caches in
order; results are diagnostic rather than randomized capacity comparisons.

Batch-256 medians:

| Partitions / windows / value bytes | Before records/s | After records/s | Before / after p95 ms |
| --- | ---: | ---: | ---: |
| 4 / 4 / 256 | 137,942 | 143,818 | 2.234 / 2.182 |
| 4 / 12 / 256 | 115,686 | 130,828 | 2.632 / 2.488 |
| 4 / 4 / 8,192 | 27,378 | 26,902 | 10.849 / 11.438 |
| 64 / 12 / 256 | 29,339 | 35,085 | 1.346 / 1.127 |

The 12-window plan loses 12 obsolete raw index probes and branches: planning time
was 1.791 -> 0.318 ms and server execution 1.239 -> 0.970 ms for 256 selected records.
Ordered base primary-key scans and indexed payload lookups remain; the remaining
empty active child can use a tiny sequential scan. No new index/reader code was
needed. The 64-partition frontier/end coverage aggregate took **0.058 ms / four buffer
hits**, using the ends primary key plus a small frontier hash join. That diagnostic
excludes topic validation, window locking, unfinished-job checking, and commit; it is
not the latency of the entire eligibility operation.

## Publishing during pending detach

In trial one, a further compacted window is reclaimed while an explicitly held old
parent reader delays concurrent detach. After observing `inhdetachpending`, one
publisher sends 64-record batches into the newer active window for one second; the
old reader is then released and cleanup finishes. This isolates the old-transaction
wait, not all DDL/I/O phases. An idle one-second phase precedes it. The monitor/old
reader, publisher, and two maintenance connections total four open connections.

For 12 windows/256-byte values, publishing measured 47,799 -> 49,277 messages/s and
p95 1.669 -> 1.553 ms. For 8 KiB values it measured 13,146 -> 10,685 messages/s and
p95 7.052 -> 9.029 ms. Ordinary publishing continued in every case. Sampled parent
relation lock lists were empty during the inter-transaction detach wait; integration
tests also verify no parent ACCESS EXCLUSIVE lock in that interval. PostgreSQL still
uses SHARE UPDATE EXCLUSIVE during detach transactions, and ACCESS EXCLUSIVE on the
obsolete child at finalization. Other partition DDL can serialize with those locks.
No claim of zero interference follows from these short, ordered samples.

Raw [maintenance](compacted-reclamation-costs.csv), [reads](compacted-reclamation-reads.csv),
[publishing](compacted-reclamation-publishing.csv), and [plans](compacted-reclamation-plans.txt).
Outputs regenerate in `build/benchmarks/compacted-reclamation/`. Existing baselines
remain unchanged. Longer production-like churn/vacuum/catalog soak testing remains
necessary before operational sizing or scheduling decisions.
