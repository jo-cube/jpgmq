# PostgreSQL measurements

These are dated, reproducible workload observations, not API contracts or sustained
capacity guarantees. Run only the harness relevant to a changed path. All harnesses
now share one disposable database fixture: administrators create/drop databases and
roles; measured library work uses an ordinary schema owner. Previously recorded
numbers are preserved and are not relabeled as new measurements.

| Command / test | Focus | Report |
| --- | --- | --- |
| `acceptanceBenchmark --args='storage toast-baseline'` / `--args='steady amplification'` | Base/TOAST reuse, vacuum cycles and candidate phase costs | [Storage amplification](storage-amplification.md) |
| `acceptanceBenchmark --args='steady capacity 40000 90 16384'` | Maintained capacity, stage costs and bounded metadata | [Maintenance capacity](maintenance-capacity.md) |
| `acceptanceBenchmark --args='steady durable'` | Common-window saturation and throughput batching | [Sustained throughput](sustained.md) |
| `acceptanceBenchmark` / `acceptanceExample` | Pool-backed end-to-end acknowledgement and public lifecycle | [Acceptance](acceptance.md) |
| `publishBenchmark` / `readBenchmark` | Batch publishing / sequential scans | Below |
| `asyncPublishBenchmark` | Sync/async occupancy, bounded connections | [Async](async-publishing.md) |
| `windowBenchmark` | Provision/activation and multi-window writes | [Windows](window-baseline.md) |
| `retentionBenchmark` | Floor validation and detach/drop | [Retention](retention-baseline.md) |
| `compactionBenchmark` | Incremental apply, TOAST/WAL and replay | [Compaction](compaction-baseline.md) |
| `compactedReclamationBenchmark` | Physical space removal | [Reclamation](compacted-reclamation-baseline.md) |
| `telemetryBenchmark` | Disabled/recording API overhead | [Telemetry](telemetry.md) |
| `MixedWorkloadIntegrationTest` / `scripts/validate-agent.py` | Interaction faults and real agent | [Resilience](resilience.md) |
| `ConsumerGroupsIntegrationTest` | Assignment query/lock costs | [Coordination](coordination-baseline.md) |
| `MaintenanceIntegrationTest` | Idle and active maintenance costs | [Maintenance](maintenance.md) |
| `TombstoneExpirationIntegrationTest` | Bounded expiration/index/WAL | [Tombstones](tombstone-expiration.md) |

## Publishing

Run with JDK 25 and Docker Compose, from the repository root. The reserved test
project must not be in use by another run.

```sh
docker compose down --volumes
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90 postgres
./gradlew publishBenchmark --warning-mode fail
# Longer trials: ./gradlew publishBenchmark --args="5 5"
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Always run the final cleanup, including after failure. The override replaces tmpfs
with a disposable Docker named volume. It requires Compose support for `!reset`.
No production settings are relaxed: `fsync=on`, `synchronous_commit=on`,
`full_page_writes=on`, `wal_level=replica`, `data_checksums=on`, and
`wal_compression=off`; shared buffers were 128 MB.

The task creates a unique database, initializes jpgmq, then drops that database
in `finally`. It warms the JVM with 50 batches of 256 records, and each trial's
writers perform 20 warmup batches. Default measurements are three independent
two-second trials per scenario, with a fresh topic per trial. Timed batches start
at a barrier; measurement ends at the last writer's completion (excluding monitor
polling and connection teardown). Row counts and summed counters are verified
after every trial. Failures stop the run rather than being retried.

Each writer repeatedly leases one dedicated real JDBC connection through the public
`Publisher` API. The harness closes the physical connection at trial end. This
excludes connection establishment and production-pool validation costs. Producer
connections equal writer count; one additional observer samples lock/I/O/LWLock
waiters every 50 ms. Records use 256-byte values, 16-byte keys where present, and
one `kind` header with an 8-byte value (25 bytes including header framing).
Payload bytes are reused by the harness; jpgmq still partitions, encodes headers,
allocates offsets/results, inserts, and synchronously commits every timed batch.

Modes: `contended` targets logical partition 0; `independent` assigns one partition
to each writer; `null-keys` round-robins each batch across eight partitions;
`keyed` hashes 256 different binary keys across eight partitions. Multi-partition
batches contend on every touched counter, even when the topic has many partitions.

Outputs: `build/benchmarks/publishing.csv` and `read-plan.txt`. The CSV reports
throughput, p50/p95 batch latency, cluster-wide WAL insert-LSN delta per message,
sampled fractions of writer backends waiting on each class, and JVM GC collection
time from MXBeans. These are coarse diagnostics, not a production capacity model.

## Recorded run

2026-11-10; Apple M4, 24 GiB host RAM, macOS ARM64; Docker Desktop 4.86.0,
engine 29.7.2, Compose 5.3.1, Linux/ARM64 VM with 10 vCPUs and 7.75 GiB RAM.
PostgreSQL 18.6 Alpine 3.24, disk-backed Docker volume; Temurin 25.0.4, 512 MiB
benchmark heap. Gradle 9.7.1, Kotlin 2.4.21, pgJDBC 42.7.14. Host filesystem,
Docker virtualization, cache state, checkpoints, and other host activity affect
results. No parameters were tuned to maximize these numbers.

Each table cell is the median of three trials. Latency is per complete publication
batch, including transaction commit. Full measurements are in [baseline.csv](baseline.csv).

| Batch | Logical partitions | Writers/connections | Workload | Messages/s | p95 batch ms | Lock waiters | WAL bytes/message |
| ---: | ---: | ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 1 | 1 | contended | 1,227 | 1.063 | 0.0% | 716.0 |
| 32 | 1 | 1 | contended | 30,596 | 1.246 | 0.0% | 492.8 |
| 256 | 1 | 1 | contended | 120,136 | 2.485 | 0.0% | 486.6 |
| 1024 | 1 | 1 | contended | 194,993 | 7.374 | 0.0% | 486.0 |
| 1 | 1 | 4 | contended | 1,558 | 5.497 | 60.5% | 18,305.0 |
| 32 | 1 | 4 | contended | 39,777 | 6.936 | 64.5% | 1,263.6 |
| 256 | 1 | 4 | contended | 153,178 | 15.063 | 69.1% | 690.7 |
| 32 | 4 | 4 | independent | 71,795 | 2.646 | 0.0% | 892.9 |
| 256 | 4 | 4 | independent | 265,407 | 5.706 | 0.0% | 615.1 |
| 256 | 8 | 4 | null-keys | 137,941 | 15.414 | 66.7% | 491.9 |
| 256 | 8 | 4 | keyed | 127,234 | 16.565 | 66.4% | 515.9 |

Batching amortized the fixed SQL/commit cost substantially. Four writers targeting
one partition spent roughly 60–70% of sampled backend time waiting on locks;
independent partitions had no sampled heavyweight lock waits and higher aggregate
throughput. Multi-partition batches still serialized on their shared counters.
WAL is cluster-wide and was particularly noisy for contended single-record trials
(2,162–21,241 bytes/message); background work and full-page WAL are included, so
these figures must not be treated as isolated per-record WAL costs. The sampling
does not establish an exact cause for that variance. GC collection time was 0–9 ms
per trial; no allocation/CPU profiling was performed.

A warm-cache sequential-read diagnostic returned 100 rows with an index scan on
`(partition_id, record_offset, window_id)`, 11 shared-buffer hits, and 0.046 ms
server execution time. This is a query-plan check, not a read-throughput benchmark.

Keep this as an initial baseline. Compare future changes on the same machine and
settings, using longer trials when diagnosing WAL/checkpoint or tail-latency
behavior. No automatic retry, asynchronous buffering, or durability shortcuts were
used.

## Sequential reading baseline

Run on the same disk-backed Compose setup as publishing:

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90
./gradlew readBenchmark --args='2 3' --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

`ReadingBenchmark` creates/drops an isolated database, seeds 16,384 records per
logical partition through `Publisher`, analyzes each topic, then runs three
two-second trials per workload. Values are deterministic incompressible binary
payloads of 32, 256, or 4,096 bytes, plus 16-byte keys and 25-byte encoded headers.
A reader uses the internal poller with an 8 MiB budget and batches of 1–1,024.
The finite corpus is scanned repeatedly by explicitly starting a new cursor
sequence at zero at EOF. This measures repeated sequential scans, not unique
messages consumed or durable group commits. Eight warmup polls precede each
trial; trials and scenarios also progressively warm the JVM/cache.

One dedicated physical connection per reader/writer is leased repeatedly, as in
the publishing harness; connection establishment/pool validation are excluded.
With one reader and four partitions, polls rotate across all four; with four
readers, each reads one independent partition. The mixed case adds one publisher
writing partition 0 in committed batches of 256, so its reader scans a growing log
while others wrap their fixed corpora. It measures overlapping database activity,
not end-to-end delivery latency. All workers start at a barrier. Throughput uses
actual reader completion time; p50/p95 latency covers nonempty polls. Empty EOF
queries and cursor reset costs remain in throughput and query counts.

Outputs: `build/benchmarks/reading.csv` and `bounded-read-plan.txt`. JDBC query
executions are counted directly; each partition read is one SQL statement/round
trip, without separate metadata queries. Query counts include empty EOF reads.
The observer samples reader lock/I/O/LWLock waits every 50 ms. GC time is a coarse
process-wide MXBean delta during the timed work. Row counts are checked against
summed counters after each trial. The benchmark uses the real header decoder and
allocates returned binary payloads and records.

### Recorded read run

2026-11-10, on the same host, Docker, PostgreSQL 18.6, JDK 25.0.4, 512 MiB heap,
and durable database settings described above. Three two-second trials per case;
13,904,208 timed records returned across all 30 trials. Medians below; full results
are in [read-baseline.csv](read-baseline.csv). Reader and writer counts equal their
physical connection counts; an additional observer connection samples waits.

| Batch | Value bytes | Partitions | Readers | Writers | Records/s | p95 poll ms | Queries/nonempty poll | Published/s |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 256 | 1 | 1 | 0 | 3,137 | 0.379 | 1.000 | — |
| 32 | 256 | 1 | 1 | 0 | 83,115 | 0.449 | 1.002 | — |
| 256 | 256 | 1 | 1 | 0 | 278,394 | 1.823 | 1.015 | — |
| 1,024 | 256 | 1 | 1 | 0 | 416,762 | 3.859 | 1.062 | — |
| 256 | 32 | 1 | 1 | 0 | 355,813 | 1.054 | 1.015 | — |
| 256 | 4,096 | 1 | 1 | 0 | 48,108 | 7.126 | 1.013 | — |
| 256 | 256 | 4 | 1 | 0 | 240,716 | 1.964 | 1.015 | — |
| 256 | 256 | 4 | 4 | 0 | 432,614 | 4.016 | 1.015 | — |
| 256 | 4,096 | 4 | 4 | 0 | 52,380 | 23.638 | 1.010 | — |
| 256 | 256 | 4 | 4 | 1 | 400,692 | 4.423 | 1.012 | 34,141 |

Readers had no sampled heavyweight lock waits. One mixed-workload trial sampled
0.6% LWLock waits; other trials sampled none. The four-reader 4 KiB
case sampled I/O waits at 0.7–3.4% of reader backend observations and barely
increased aggregate throughput over one reader. Large payload transfer, TOAST
access, cache size, and Docker overhead can all contribute; this run does not
isolate their individual costs. The concurrent writer reduced median 256-byte
read throughput by about 7%. This is observed interference, not a production
capacity estimate. GC collection time was 0–5 ms per trial; no CPU/allocation
profile was collected.

The [bounded read plan](bounded-read-plan.txt) fetched 256 rows with an ordered
candidate index scan and 256 indexed payload lookups: 784 shared-buffer hits,
0.357 ms execution time, no full-table scan. The extra lookups keep payload
transfer bounded by bytes rather than fetching the entire count-limited result.
The [two-window integration plan](window-read-plan.txt) uses `Merge Append` over
both primary-key indexes, followed by indexed lookups with runtime window pruning:
100 rows, 310 buffer hits, 0.278 ms execution. These warm-cache plan diagnostics
exclude client transfer/decoding and are distinct from end-to-end poll latency.
No new indexes, planner settings, durability shortcuts, or producer changes were
introduced. The original publishing baseline is unchanged and was not rerun.

## Compaction and combined replay

`./gradlew compactionBenchmark --args='10000 3' --warning-mode fail` uses the same
disk-backed Compose setup. It measures complete bounded preparation/publication,
TOAST/base/WAL growth, ordered replay, and simultaneous newer-window appends.
See [methodology and results](compaction-baseline.md).

## Compacted-window reclamation

`./gradlew compactedReclamationBenchmark --args='1 3' --warning-mode fail` uses the
same disposable disk-backed Compose setup. It measures raw-partition removal,
retained base/metadata space, replay before/after, vacuum separately, and publishing
while detach waits on an old snapshot. See [methodology and results](compacted-reclamation-baseline.md).
