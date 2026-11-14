# PostgreSQL performance

These measurements describe bounded operating points, not a production SLA or
indefinite capacity. Throughput depends on payload size, batching, partition overlap,
key churn, PostgreSQL storage/networking and application processing. No application
processing delay is simulated. The [reviewed results](results.json) retain selected
configuration, stage, resource and backlog evidence; generated reports belong under
`build/benchmarks/` and are not checked in.

## Maintained workloads

The Gradle `benchmark` task defaults to a small sync/async delivery smoke run.
It offers enough records to exercise batching and durable acknowledgements, but its
short duration cannot establish capacity. Run only the profile relevant to a question:

| Command arguments | Purpose | Bounds / cost |
| --- | --- | --- |
| `allocation LABEL` | Offset reservation and complete 256-record publication across 1/8/64/256 partitions | Three 128-call trials after 32 warmup calls per case; 425,984 published records / 512-MiB WAL guard |
| `idle LABEL` | Empty-poll XIDs, WAL and pooled JDBC latency; small raw-layout samples | 640 measured empty polls, 8,192 records at 256 B / 1 KiB |
| `quick` | Transactional sync and async delivery, two writers and two consumer members | 4,096 warmup + 8,192 measured records, 256-byte values |
| `payloads` | Finite sync/async delivery at 256 B, 1 KiB and 8 KiB | Fixed per-case counts, at most 250K measured records total |
| `sustained throughput` | Default versus throughput-oriented sync batching | 8 / 20 measured seconds; fixed record/WAL budgets |
| `sustained async` | Full async batches and acknowledgement | 5 seconds after warmup; 1.8M-record cap |
| `sustained payloads` | Async 1 KiB / 8 KiB end-to-end delivery | Two 10-second phases, 2.5 GiB WAL/relations per case |
| `sustained batching` | Poll size, publish size and deliberate 1-second coalescing delay | Five bounded cases; opt-in high-write comparison |
| `sustained maintenance RATE SECONDS [KEYS]` | Continuous hot-key publishing with automatic maintenance | 20–80K/s, 15–90 measured seconds, 15-second warmup, at most 5.01M records / 4 GiB WAL and relations |
| `sustained vacuum` | Several default autovacuum cycles under continuous churn | 20K/s, 15 + 180 seconds; 4M records / 4 GiB WAL / 1 GiB relations |
| `storage small` / `storage toast` | Production compaction phases, WAL, heap/index/TOAST reuse | 24,576 records, 4,096 keys, 256 B / 8 KiB; 1.5 GiB WAL / 768 MiB relations |
| `architecture [locks\|memory-candidates\|pruning]` | Focused partition plans, MultiXacts and candidate-protocol experiments | Tiny 256-child fixtures; optional profiles isolate one question; never an application database |
| `polling plans` / `polling delivery` | Pruned versus reference SQL, prepared plans and durable acknowledgements during DDL | 1/16/64/256 tiny children; delivery uses two 65,536-record cases with 256-byte values; 256-MiB WAL cap per profile |

The finite `quick` and `payloads` profiles check every body and report publication
phase duration separately from complete delivery including drain. Their phase-rate
labels are deliberately distinct; neither is a common-window sustained-capacity
measurement. Use the sustained profiles for that question.

Bounds are checked at operation/monitor boundaries, not hard limits on one SQL
statement's WAL, memory or latency. One oversized record can exceed a byte target.
Do not run every profile as a routine suite. Start small and stop when the evidence
answers the question; larger profiles may write several GiB.

```sh
# Disk-backed validation and selected representative measurements.
just postgres-up
just bench-quick
./gradlew benchmark --args='storage small' --warning-mode fail
# High-write profiles are explicit, for example:
# ./gradlew benchmark --args='sustained maintenance 40000 90 16384' --warning-mode fail
just postgres-down
```

For exploratory high-write work, use default `docker compose up -d --wait` (tmpfs)
and `docker compose down --volumes` instead. Never relabel tmpfs timings as durable
disk performance. Keep PostgreSQL's fsync, synchronous commit and full-page writes on.
Fixtures create/drop unique databases and ordinary owners; measured work requires
no extension, monitoring role, server tuning or external service. Caches should be
preserved. Do not use the reserved Compose project concurrently with another run.

The [offset allocation comparison](allocation.md) measures bulk counter updates
against per-partition JDBC batching, including complete publication latency.
The [PostgreSQL architecture review](postgresql-review.md) records the focused
probe's methodology, findings and experimental limitations. Its alternative SQL
and candidate representations are investigation code, not production options.
The [polling comparison](polling.md) covers the implemented conservative pruning
and its remaining limits. The architecture probe retains its original reference SQL.

## Measurement contract

The sustained harness pre-opens a Hikari pool of 12 connections. Normally two
publisher workers and two group members share eight logical partitions. A
65,536-record or approximately 64-MiB acknowledgement credit window bounds offered
work. Foreground cases give writers independent partition affinity; hot-key
maintenance cases share partitions and keys. Async receipts and payload ownership
are bounded. This closed-loop backpressure can saturate the system without claiming
an unlimited open-loop arrival rate.

Warmup and measurement use one uninterrupted stream. Offered, successfully committed,
delivered and durably acknowledged counts share the **same measured interval**.
After admission stops, backlog drains separately; drain time never inflates the
measured acknowledgement rate. Latency is offering to successful acknowledgement,
excluding separately reported credit wait. A small rate difference can reflect
warmup backlog reduction or a batch straddling the cutoff. Record-budget exhaustion
before the interval ends fails a capacity run.

Receipts are matched to delivered identities/offsets, with binary metadata and
partition ordering checks. Final durable positions must reach producer ends.
Compacted cases compare a fresh explicit bootstrap with the latest successfully
published keyspace. Superseded history is allowed to disappear; this is not evidence
that every compacted event survives. Correctness tests separately cover full binary
round trips, fencing, rollback, cancellation and ambiguous outcomes. No uncertain
commit is automatically retried.

Once-per-second samples track partition ends, durable cursors, frontiers, sealed
deficit, storage, tuples/vacuum, lock waiters, transaction age, pool usage and JVM
heap. Sealed deficit uses the latest sealed end per partition, not the sum of
cumulative window ends. It naturally oscillates with window eligibility; compare
trends while publishing continues, not just final drainage. Frontier differences
count source records only in these dense fixtures; gaps generally count offsets.

JDBC execution timers include network/lock waits and can exclude later result
decoding. Source acquisition/sizing/key selection share one bounded SQL execution;
timers are not PostgreSQL CPU profiles. Concurrent stage totals overlap and must
not be added as elapsed wall time. CPU/allocation/GC include harness, driver and
in-memory test telemetry. Percentiles sample bounded observation sets. WAL is a
cluster-wide LSN delta, including vacuum, metadata and full-page images. Tuple
estimates and adjacent position snapshots can lag exact transaction boundaries.

## Recorded environment

Observed 2026-11-12 on Apple M4 / 24 GiB, macOS ARM64; Docker engine 29.7.2,
Compose 5.3.1, Linux ARM64 VM with 10 vCPUs and 7.75 GiB. PostgreSQL 18.6 Alpine
3.24, Temurin 25.0.4, Kotlin 2.4.21, Gradle 9.7.1 and pgJDBC 42.7.14; benchmark
heap 512 MiB. Shared buffers were 128 MB with ordinary autovacuum/checkpoint
behavior. These are single-machine, single-trial observations, not confidence
intervals or evidence across arbitrary production storage/network configurations.

## Foreground delivery

All rows below use disk-backed storage, with no active maintenance work. Batches
are maximum producer / consumer record counts. Larger payloads use 16-MiB budgets;
the tuned 256-B case uses 8 MiB. Warmup and final drain are excluded from rates.

| Mode / value | Measured s | Batch / poll | Published/s | Acknowledged/s | Ack p50 / p95 / p99 ms | Drain s |
| --- | ---: | ---: | ---: | ---: | --- | ---: |
| Sync / 256 B | 8.01 | 256 / 256 | 100,980 | 101,044 | 649 / 694 / 708 | 0.535 |
| Sync / 256 B | 20.01 | 1,024 / 8,192 | 224,784 | 224,861 | 29 / 42 / 56 | 0.055 |
| Async / 1 KiB | 10.02 | 1,024 / 8,192 | 104,406 | 104,355 | 117 / 166 / 316 | 0.108 |
| Async / 8 KiB | 10.02 | 1,024 / 8,192 | 13,978 | 13,953 | 448 / 653 / 747 | 0.358 |

The combined 256-B batching policy delivered 2.23× the acknowledgement rate, with
actual acknowledgement batches increasing from 256 to about 2,076 records. Consumer
commit calls fell from approximately 396/s to 109/s across two members. The tuned
run published/acknowledged about 4.50M records during 20 seconds, with sampled backlog
at most 7,168; the default policy saturated its 65,536-record credit window. This
demonstrates useful SQL/transaction amortization, not minutes or hours at saturation.

Async batches were nearly full: 1,024 for 1 KiB, about 1,022 for 8 KiB. Low occupancy
was not the large-value bottleneck. A tmpfs comparison with 256-B values observed
242K acknowledged/s with async batches of 1,024 (5 seconds), versus 270K/s at 4,096
(3 seconds), with p99 increasing from 74 to 250 ms. Adding a deliberate one-second
delay between polls reduced throughput to about 20K/s and raised p99 to 6.4 seconds.
Accepting latency alone does not improve throughput. These short observations do
not justify changing ergonomic defaults.

Phase WAL was 406 MB / 2,235 MB for the two sync cases and 1,529 MB / 1,409 MB for
the async payload cases. JVM CPU was 3.39 / 11.27 / 4.89 / 3.84 seconds; allocation
2.30 / 12.04 / 5.81 / 3.82 GB; GC 19 / 99 / 34 / 204 ms. Pool acquisition was
negligible, with no sampled waiters and peak borrowing six. The tuned case spent
21.44 summed seconds in INSERT execution; reads occupied 18.68 of 39.84 consumer
connection-loan seconds. Commit outliers reached 181 ms without isolating the I/O
cause. Large-payload transfer, TOAST and decoding need evidence before optimization.

## Maintained compacted workloads

These cases use 256-B values, shared hot keys, recurring tombstones/resurrection,
a two-second seal delay and tombstone lifetime, 64-MiB / one-hour rotation and two
competing embedded maintenance handles. They intentionally offer below foreground
capacity. These are measured configurations, not the current default window policy:
[rotation and idle-poll evidence](consumer-efficiency.md) explains the current limits.
The retained rates do not qualify sustained maintenance under the larger windows.

| Medium | Keys | Measured s | Published/s | Ack/s | Folded offsets/s | Sealed deficit start → end | Ack p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| Tmpfs | 1,024 | 30 | 80,013 | 79,842 | 87,588 | 504,544 → 196,320 | 133 |
| Tmpfs | 16,384 | 30 | 80,007 | 79,905 | 71,826 | 775,632 → 934,128 | 135 |
| Tmpfs | 16,384 | 45 | 59,996 | 60,018 | 65,887 | 399,312 → 178,176 | 124 |
| Disk | 16,384 | 90 | 40,010 | 39,998 | 40,169 | 218,112 → 167,936 | 124 |

The larger-keyspace 80K/s case accumulated maintenance work and is **not qualified**
as sustainable. The 60K/s tmpfs case reduced backlog while publishing continued.
The durable 40K/s case reclaimed nineteen windows, applied 798,720 key winners,
expired 15,376 tombstones and pruned 162 obsolete metadata rows during the phase.
Foreground backlog stayed at or below 5,120 sampled offsets; sealing-end rows stayed
at or below 24 and began/ended at 16. A final bootstrap matched live state.

The durable phase generated 2,549 MB WAL, used 26.0 JVM CPU seconds, allocated
12.60 GB and spent 68 ms in GC. Peak borrowing was six with no sampled waiters;
sampled heap stayed below 380 MB. Retained relations peaked at 480 MB and ended
at 368 MB versus 217 MB initially. Base heap grew from 31 to 188 MB over 90 seconds:
source reclamation alone is not a bound on MVCC base bloat. These observations
support progress at the offered operating points, not indefinite maintained capacity.

## Storage amplification and phase costs

A separate tmpfs workload at 20K/s ran for 180 measured seconds after 15 seconds
of warmup, spanning three default base autovacuums. Logical live state remained
approximately 3.7–4.7 MB across at most 16,384 keys. Heap plateaued around 104 MB,
then 116 MB, then fell to 94.8 MB while publishing continued; indexes reached a
measured 14.5 MB plateau. Changed-row CTIDs confirmed reuse below earlier heap-file
high-water marks. Estimated dead tuples repeatedly rose and fell with vacuum.
That is evidence of finite-cycle reuse, not an indefinite bound or proof of the
same footprint at 40K/s. Long snapshots and delayed vacuum can raise the high-water
mark. VACUUM normally makes space reusable without shrinking relation files.

This phase published 20,001/s and acknowledged 20,007/s over the same interval,
with backlog at most 2,048. It generated 2.607 GB WAL and reclaimed eighteen windows.
Compaction consumed 29.15 summed seconds: candidate persistence 9.84, source
selection 7.13, base delete/insert 5.46. Controller locking cost 0.35 seconds;
peak borrowing was five with no sampled waiters. JVM allocation was 12.80 GB and
GC 94 ms. Twenty exact read-only base diagnostics cost 0.836 seconds total.

The storage probe isolates three 8,192-record waves over 4,096 keys and four logical
partitions. It explicitly folds/reclaims, then performs diagnostic ordinary
`VACUUM (ANALYZE)` after wave two. This is a reuse experiment, not automatic policy.
A disk-backed 8-KiB-value run observed:

| Phase | Logical MB | Heap MB | Index MB | TOAST including index MB |
| --- | ---: | ---: | ---: | ---: |
| First fold | 33.68 | 1.16 | 0.75 | 70.21 |
| Second fold | 31.58 | 2.26 | 1.06 | 133.82 |
| Diagnostic vacuum | 31.58 | 2.26 | 1.06 | 133.82 |
| Third fold | 33.68 | 2.26 | 1.32 | 134.75 |

All 4,096 changed rows reused the existing heap range after vacuum. TOAST grew only
0.93 MB while replacing roughly 34 MB of live values. Byte-bounded jobs can persist
intermediate representatives within one window, explaining amplification above
final live state. The probe used 35 jobs: total prepare 0.664 s, publish 1.425 s;
candidate insertion 0.400 s, source selection 0.050 s, base deletion 0.176 s and
insertion 1.070 s. Preparation/publication WAL was 6.04 / 227.21 MB, with 456.89 MB
for the whole probe including append, diagnostic rollback and cleanup.

Each new standalone job uses three explicit transactions plus one auto-commit selection read,
borrowing four connections sequentially; measured jobs issued sixteen statements.
A rolled-back 1,024-row INSERT diagnostic spent about 90–92% of execution time in
three per-row referential-integrity checks. Candidates store source references,
not payload copies. This identifies database work without proving CPU saturation.
The retained source plan used indexed acquisition, bounded in-memory sorting and
indexed payload fetches. Current probes regenerate plans outside timed phases.

A MERGE experiment improved complete compaction time only about 4% and increased
publication WAL 2–3%, with essentially the same heap/TOAST reuse. Candidate-schema
normalization likewise failed to improve complete maintenance progress. Neither
alternative was retained. No custom vacuum manager, fillfactor, new index, worker
pool or changed storage protocol is justified by this evidence.

## Limits and further work

Foreground throughput and maintained capacity are different measurements. Short
trials, small keyspaces and trivial processing do not qualify larger values, skew,
production network RTT or multi-hour checkpoint/vacuum behavior. Sampling can miss
short lock waits; PostgreSQL file reuse is not physical shrinkage. Candidate
persistence, larger keyspaces and higher-rate durable multi-vacuum observations
remain useful research, not blockers requiring speculative optimization.

Protocol checks remain in real-PostgreSQL integration tests: query plans, interrupted
detach, window boundaries, ownership races, bootstrap validity and deletion-history
fencing are correctness evidence rather than standalone performance products.
The full suite and [real-agent check](../docs/development.md) validate behavior;
performance profiles never weaken those guarantees or relax durability.

PostgreSQL documents [statistics](https://www.postgresql.org/docs/18/monitoring-stats.html),
[EXPLAIN](https://www.postgresql.org/docs/18/using-explain.html) and
[vacuum/reuse](https://www.postgresql.org/docs/18/routine-vacuuming.html).
