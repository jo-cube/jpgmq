# PostgreSQL publishing baseline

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
