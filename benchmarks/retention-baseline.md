# Retention and replay-floor baseline

Measured 2026-11-11 with PostgreSQL 18.6 Alpine 3.24, JDK 25.0.4,
Kotlin 2.4.21, Gradle 9.7.1 and pgJDBC 42.7.14. Apple M4/macOS ARM64,
24 GiB host RAM; Docker Desktop 4.86.0, engine 29.7.2, Compose 5.3.1.
The disposable benchmark volume is disk-backed, with `fsync`, `synchronous_commit`,
and `full_page_writes` enabled. Older baseline artifacts are unchanged.

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait --wait-timeout 90 postgres
./gradlew retentionBenchmark --args='2 3' --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Use the reserved Compose project exclusively and stop existing test containers
before switching storage modes. The task creates/drops its database in `finally`.
Arguments are seconds per I/O phase and trials (defaults 2/3).
[Raw measurements](retention-costs.csv) contain 108 rows; generated originals live
under `build/benchmarks/retention`. Each fresh topic has 4 or 256 logical partitions,
four physical windows, and one-hour retention. Values are deterministic incompressible
256-byte arrays, keys 16 bytes, empty headers 5 encoded bytes: 277 binary bytes/record
before metadata/framing. Each window is seeded through Publisher with 4,096 or 32,768
records respectively, evenly distributed. Fixture seal timestamps are aged in SQL
instead of waiting an hour; production maintenance uses unmodified database seal time.

One producer connection publishes synchronous batches of 256, warming up for 20 calls
before each two-second phase. One reader connection performs sequential reads on
rotating logical partitions with a 256-record/1 MiB bound, resetting a partition's
cursor only when it reaches the end of its benchmark corpus. Empty calls count in
latency and query totals. Reads warm up for 20 calls. Producer and reader phases run
sequentially; there is no concurrent writer in these timing samples. Retention then
removes three windows and leaves the active window. Repeated corpus scans, warm JVM/
caches, ordered phases, changing corpus size, checkpoints and host activity make these
operational observations, not a causal estimate of throughput changes or production capacity.

| Logical partitions | Read mode / physical windows | Records/s | p50 / p95 ms |
| ---: | --- | ---: | ---: |
| 4 | unchecked diagnostic / 4 | 250,258 | 0.868 / 1.840 |
| 4 | validated / 4 | 221,038 | 1.029 / 2.089 |
| 4 | validated / 1 | 227,011 | 0.982 / 2.025 |
| 256 | unchecked diagnostic / 4 | 215,786 | 0.863 / 1.526 |
| 256 | validated / 4 | 187,993 | 1.016 / 1.912 |
| 256 | validated / 1 | 177,146 | 0.941 / 1.760 |

Cells are medians of three trials; latency columns take medians of per-trial
percentiles, not pooled percentiles. The unchecked diagnostic executes only the
existing bounded record query in the same short transaction; it is deliberately
unsafe for use with retention and is not an application API. Validated reads add one
indexed share-lock query, about 0.15–0.16 ms to median latency in this run. Both
variants include commit and exclude connection establishment; the harness uses the
caller-connection primitive. Standalone reads also select READ COMMITTED, while a
public consumer already operates on READ COMMITTED connections. A complete poll
validates all its cursors with **one** floor query, not one per partition/record.
The [query plans](retention-query-plans.txt) uses `replay_floors_pkey`, six buffer hits,
0.020 ms planning and 0.031 ms execution for one position. The accompanying tmpfs
eligibility diagnostic takes 0.036 ms execution over three window-metadata rows;
PostgreSQL reasonably chooses small sequential metadata scans, never a log scan.
The partial `(topic_id, window_id)` index excludes completed windows for larger
histories; this run does not quantify very large metadata catalogs.

| Logical partitions | Publish before / after messages/s | p50 batch before / after ms |
| ---: | ---: | ---: |
| 4 | 122,355 / 120,401 | 1.959 / 1.895 |
| 256 | 40,992 / 40,243 | 6.027 / 5.949 |

These roughly -1.6%/-1.8% throughput differences are within this short run's variability;
the publisher SQL and locking protocol are unchanged. The raw `statements` column
uses zero for these publishing rows because statement counts were not instrumented.
Read counts are calculated from calls; maintenance counts are intercepted JDBC
execute calls. Counts exclude implicit BEGIN/COMMIT, isolation/pool reset operations,
and PostgreSQL's internal DDL transactions/catalog work.

| Logical partitions | Floor publication p50 / p95 ms | Cleanup p50 / p95 ms | DETACH p50 ms | DROP p50 ms |
| ---: | ---: | ---: | ---: | ---: |
| 4 | 6.631 / 9.656 | 13.407 / 17.565 | 1.377 | 1.611 |
| 256 | 7.696 / 8.462 | 13.157 / 14.555 | 1.310 | 1.499 |

Each lifecycle cell pools nine samples (three windows × three trials); p95 uses
`floor((n-1)*0.95)`. Publication/cleanup include unpooled connection establishment,
resource cleanup and synchronous commits. Publication uses five SQL statements and
O(P) floor locks/updates; the separately measured recovery/cleanup invocation uses
seven. A normal combined `reclaim` call uses ten. DETACH/DROP cells time only their
execute calls; DROP's enclosing commit is included in cleanup. Floor-publication
maximum was 24.932 ms for 4 partitions and 8.991 ms for 256; nine samples do not
characterize long-tail behavior. Ineligible checks use two statements per call:
median per-trial p50 was 5.933/5.403 ms including unpooled connection setup and commit.

The three dropped children account for 5.07 MiB (4 partitions) or 38.98 MiB
(256 partitions) per trial, measured with `pg_total_relation_size` immediately before
drop, including indexes/TOAST. Four attached children become one. This is relation
storage released inside PostgreSQL, not a claim that Docker's host volume shrinks.
No record DELETE or log vacuum is issued. Metadata/boundaries remain; cumulative
metadata grows with the historical window count. WAL rates and CPU/allocation profiles
were not collected.

The [integration diagnostics](retention-progress-costs.txt) use tmpfs, unpooled
connections and should not be compared directly with disk-backed timing cells.
Public steady polling of three partitions uses seven explicit statements per call,
batch commit seven; repeating an older committed batch uses five. The diagnostic
observed one peak foreground connection and none retained during application work.
For 1,000 partitions, internal initialization uses five statements, advancing progress
six, and unchanged commit five, regardless of record count. These are one additional
floor query per operation compared with the preceding protocol; first public polling
also validates its newly installed poller's cursors. Group inspection remains one
statement. There is no per-record retention query or new producer query.

Deterministic integration tests inspect real lock waits: floor publication waits on
in-flight validated reads/commits, then rejects waiting stale readers/committers.
Concurrent detach holds the reduced parent lock and waits on an intentionally retained
old transaction while new appends and valid reads proceed. Cancellation and backend
termination leave a pending detach that FINALIZE recovers. FINALIZE runs on the
metadata-lock connection: a separate older guard transaction would itself be among
the snapshots PostgreSQL waits for. Long transactions can delay maintenance, including
FINALIZE waits involving unrelated snapshots; no production wait distribution was
sampled. DROP and completion metadata are transactional together. No consumer-group
progress is rewritten by retention, and no JVM-local or session advisory lock is used.
