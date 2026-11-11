# Storage-window rotation baseline

Measured 2026-11-11 on PostgreSQL 18.6 Alpine 3.24, JDK 25.0.4, Kotlin 2.4.21,
Gradle 9.7.1 and pgJDBC 42.7.14. Apple M4/macOS ARM64, 24 GiB host RAM;
Docker Desktop 4.86.0, engine 29.7.2, Compose 5.3.1. The recorded run uses the
repository's disposable **disk-backed** benchmark volume, with `fsync=on`,
`synchronous_commit=on`, `full_page_writes=on`, and 128 MiB shared buffers.
Existing baseline files are unchanged.

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90 postgres
./gradlew windowBenchmark --args='2 3 8' --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Use the reserved test project exclusively, with existing test containers stopped
before switching its storage configuration. Always run cleanup after failure.
The task creates/drops its own database in `finally`. Arguments are seconds per
publishing measurement, trials, and rotations (defaults 2/3/8). Raw outputs are
`build/benchmarks/windows/{lifecycle,publishing}.csv`; this run is preserved in
[window-lifecycle.csv](window-lifecycle.csv) and [window-publishing.csv](window-publishing.csv).

Each fresh trial topic has 4 or 256 logical partitions. One producer leases one
physical JDBC connection through the public `Publisher`, synchronously publishing
256-record batches with deterministic incompressible 256-byte values, 16-byte keys,
and empty headers (5 encoded bytes): 277 binary bytes/record before row metadata.
Explicit partition selection distributes each batch across all logical partitions.
A separate management connection provisions/activates windows and samples WAL LSNs.
No consumer or concurrent maintenance runs during these latency measurements.
Connection setup and pool validation are excluded. Each publishing phase warms up
with 30 batches, then measures for two seconds; phases run before and after eight
rotations, so each topic ends with nine physical windows regardless of its logical
partition count. Only the first and final windows receive records in this workload.

Lifecycle timings include SQL and synchronous transaction commit. Each provisioning
and activation is committed separately. The 24 samples per partition count are
pooled across three trials; p95 uses `floor((n-1)*0.95)` in sorted order.

| Logical partitions | Provision p50 / p95 ms | Activation p50 / p95 ms |
| ---: | ---: | ---: |
| 4 | 2.778 / 3.379 | 1.656 / 2.080 |
| 256 | 2.833 / 3.363 | 4.542 / 5.581 |

Provisioning has four client SQL statements (definition lookup, metadata insertion,
standalone table creation, attachment). Activation has six (topic gate, candidate
check, bulk boundary insert, old/new state updates, pointer update). These counts
exclude implicit BEGIN/COMMIT and server-side constraint/catalog work. Activation
writes one boundary per logical partition; provisioning creates one child table and
one primary-key index per physical window, plus PostgreSQL's associated TOAST objects.
There is no per-record lifecycle check or new publisher query. Uncontended activation
cost rises with the partition-boundary rows, while physical provisioning stays similar.

Publishing cells below are medians of three trials; latency columns take the median
of the three per-trial percentiles, not a pooled percentile. Throughput includes allocation, insertion,
and commit, excluding warmup and connection cleanup.

| Logical partitions | Physical windows | Messages/s | p50 / p95 batch ms |
| ---: | ---: | ---: | ---: |
| 4 | 1 | 126,231 | 1.829 / 2.377 |
| 4 | 9 | 124,808 | 1.834 / 2.251 |
| 256 | 1 | 41,616 | 6.007 / 6.797 |
| 256 | 9 | 41,899 | 6.136 / 6.612 |

Nine windows changed median throughput by about -1.1% and +0.7%, respectively.
Short ordered trials, warmed caches/JVM, growing logs, checkpoints, and Docker/host
activity preclude attributing small differences to routing. This is an operational
baseline, not a production capacity estimate or a sustained-concurrency benchmark.
Cluster-wide WAL medians were 486 bytes/message for 4 partitions, and 623 versus
1,206 for 256 partitions. The latter varied from 623 to 1,352 within trials and
includes unrelated/background/full-page WAL; it does not isolate a window overhead.
No CPU/allocation profiling or sampled lock-wait rates were collected.

Integration tests directly inspect `pg_locks`: attachment holds parent
`ShareUpdateExclusiveLock`, not `AccessExclusiveLock`, and permits concurrent appends
and reads while its transaction remains open. Activation holds only the topic row
fence and metadata locks, waits for an intentionally blocked publisher, and blocks
later publishers once acquired; ordinary reads and unrelated topics still progress.
These artificial waits prove serialization rather than quantify production wait time.
PostgreSQL row-lock waiters do not provide a FIFO admission contract.

The [five-window read plan](rotation-read-plan.txt) is from the integration tmpfs
setup, not the timed disk-backed publishing trials: 25 rows spanning offsets 590–614,
89 shared-buffer hits, 1.111 ms planning, 0.195 ms execution. `Merge Append` uses all
five primary-key indexes for the bounded candidate prefix; payload lookups prune
irrelevant windows at execution. No sequential scan or additional index is needed.
Candidate scans still consult old-window indexes because offset predicates do not
constrain the physical window key. Catalog/planning costs therefore grow with window
count; this run does not justify thousands of tiny windows or a rotation cadence.
No replay boundaries, retention, or compaction were enabled.
