# Bounded asynchronous publishing comparison

Run from the repository root:

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew asyncPublishBenchmark --args='1024'
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The optional argument is records per writer (256–4,096). The task creates and drops
an isolated database and ordinary application role. Output goes to
`build/benchmarks/async-publishing.csv`. The reviewed run is preserved in
[async-publishing.csv](async-publishing.csv); earlier publishing baselines are unchanged.

## Method

JDK 25.0.4, Gradle 9.7.1, Kotlin 2.4.21, pgJDBC 42.7.14, PostgreSQL 18.6 Alpine 3.24
on Docker Desktop, with a disposable disk-backed volume. `fsync`,
`synchronous_commit`, and `full_page_writes` were all on. One physical connection
per writer was reused for every mode through a benchmark-only logical borrow/close
adapter, avoiding connection-establishment costs. A separate observer connection
sampled this role's lock waits every 10 ms and collected public WAL LSNs. Production
code requires no privileged monitoring or tuning.

Inputs use deterministic incompressible 256-byte or 4-KiB values, 8-byte keys, and
explicit partitions. The two-writer case writes independent partitions. A common
128-record warmup precedes measurements. Each case compares synchronous individual
calls, synchronous explicit batches, and individual async submissions with a 10-ms
linger and the indicated batch limit. Payload allocation is outside timing.
The measured set contains 15,360 records (about 15 MiB of input); measured WAL
totaled 21.7 MB. No historical benchmark suites were rerun.

## Results

| Batch / partitions / value / writers | Sync single msg/s | Sync batch msg/s | Async msg/s | Async p95 ms | Async records/commit |
| --- | ---: | ---: | ---: | ---: | ---: |
| 32 / 1 / 256 B / 1 | 1,145 | 30,028 | 25,519 | 32.0 | 32 |
| 256 / 8 / 256 B / 1 | 1,198 | 92,691 | 39,452 | 14.4 | 204.8 |
| 32 / 4 / 4 KiB / 1 | 1,007 | 12,879 | 9,456 | 103.0 | 32 |
| 256 / 2 / 256 B / 2 | 1,922 | 157,526 | 77,939 | 18.7 | 256 |

Async latency includes admission and waiting behind buffered work, from before
`submit` to receipt completion. Sync latency measures each publish call. These
are different service patterns: async throughput improves greatly over individual
transactions, while explicit prebatched synchronous calls avoid queue/receipt
overhead. Submitting the entire bounded workload at once increases async tail
latency. The 8-partition async case flushed a partial batch on elapsed time.

Observed peak producer connections equaled writer count (one or two), never record
or partition count. All modes produced exactly the requested records. No sampled
producer waited on a PostgreSQL lock; sampling can miss short waits. Same-partition
serialization remains covered by deterministic integration tests and the existing
synchronous baseline rather than another large workload here.

For 256-byte values, async WAL was approximately 460–478 bytes/record versus
680–750 for individual transactions, and close to explicit batching. For 4-KiB
values exercising TOAST, async and explicit batches both generated about 4,779
bytes/record versus 4,987 individually. No additional write protocol or SQL was
introduced by async batching.

Approximate JVM allocations were 1.4–1.7 KiB/record for async 256-byte inputs,
1.0–1.1 KiB for explicit batches, and 8.4–9.0 KiB for individual calls. With
4-KiB values these were 5.3, 5.1, and 12.4 KiB respectively. The estimate sums
live-thread allocation counters and includes observation and receipt callbacks;
it is not a retained-heap measurement. Observed collection time was 0–1 ms per case.

This is a small resource-bounded comparison, not a capacity estimate: only four or
five transactions appear in some batch cases, modes run in fixed order, and JIT,
container scheduling, checkpoints, and shared WAL can affect results. One initial
run exposed monitoring-delay contamination in elapsed time; the preserved corrected
run measures writer completion directly. Large repeated runs are unnecessary to
establish this initial baseline. The disposable database, role, containers, and
volume were removed after validation; Gradle and image caches were preserved.
