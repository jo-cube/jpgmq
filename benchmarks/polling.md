# Partition-pruned polling

The reader binds a conservative physical lower window bound for both raw-log
references. Parameterized payload lookups remain separate from the count/byte sizing
prefix. The [architecture guide](../docs/internals/architecture.md#reads-and-replay-validity)
explains the sealing-end proof, floor locks and compacted snapshot contract.
No schema, producer, public API or dependency changed.

## Reproduction

```sh
# Exploratory plans: tiny tmpfs fixtures, ordinary PostgreSQL durability settings.
JPGMQ_TEST_PORT=55442 docker compose --project-name jpgmq-pruning-explore up -d --wait postgres
JPGMQ_TEST_PORT=55442 ./gradlew benchmark --args='polling plans' --warning-mode=fail
docker compose --project-name jpgmq-pruning-explore down --volumes

# Representative durable comparison: owns its disposable volume, preserves caches.
JPGMQ_TEST_PORT=55442 docker compose --project-name jpgmq-test -f compose.yaml -f compose.benchmark.yaml up -d --wait postgres
JPGMQ_TEST_PORT=55442 ./gradlew benchmark --args='polling delivery' --warning-mode=fail
docker compose --project-name jpgmq-test -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Results and named-prepared-statement `EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON)`
plans go under `build/benchmarks/polling/`. Profiles use isolated databases/ordinary
owners and an eight-connection Hikari pool. Each profile checks a 256-MiB WAL budget.
No privileged monitoring, extension or tuning is required for measured operations.
The old query is retained only under `src/benchmark` as a reference. Both paths use
the current floor/ownership validation, so the comparison isolates raw SQL rather
than comparing different library binaries. Bounds lookup adds no network round trip.

Observed 2026-11-13 on Apple M4, Docker Desktop Linux ARM64, PostgreSQL 18.6 Alpine,
JDK 25.0.4, pgJDBC 42.7.14, Gradle 9.7.1. PostgreSQL used the checked-in two-CPU /
2-GiB limits and 128-MB shared buffers. Fsync, synchronous commit and full-page writes
were on. Plans used tmpfs; delivery used the disk-backed Compose override. These are
single-host, small trials, not Linux-server or managed-storage capacity qualifications.

## Query scaling

Each fixture grows through 1, 16, 64 and 256 children, with sixteen 256-byte records
per child, split between two logical partitions. Both queries read the same newest
eight records. Eight warmup calls precede 24 timed calls for each default, forced
custom and forced generic policy. Whole-reader timings additionally include borrowing,
floor/bound validation and transaction commit. Compacted fixtures use an empty base
and frontier zero to isolate recent-log fan-out; they do not measure large-base scans.

Default-policy JDBC p50, milliseconds:

| Children | Plain reference | Plain pruned | Compacted reference | Compacted pruned |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.301 | 0.270 | 0.279 | 0.273 |
| 16 | 0.389 | 0.336 | 0.432 | 0.293 |
| 64 | 0.863 | 0.333 | 0.925 | 0.483 |
| 256 | 3.079 | 0.376 | 2.966 | 0.501 |

At 256 children:

| Measurement | Plain reference → pruned | Compacted reference → pruned |
| --- | --- | --- |
| Custom-plan planning, ms | 9.552 → 0.071 | 8.612 → 0.148 |
| Cached generic execution, ms | 2.549 → 0.045 | 2.619 → 0.066 |
| Generic raw child scan nodes executed | 512 → 2 | 257 → 2 |
| Generic shared buffer hits | 513 → 10 | 269 → 14 |
| Generic subplans removed at startup | 0 → 510 | 0 → 510 |
| Whole-reader p50, ms | 3.934 → 1.155 | 3.683 → 1.178 |

Shared reads were zero in these warm, tiny fixtures. Each pruned read visits one raw
prefix child and one payload child, with a parameterized lookup per returned record
(eight here), instead of visiting every irrelevant child. Node counts are distinct
executed plan nodes, not the sum of their loop counts.
Custom plans omit the children during planning; generic plans remove them at startup.
Generic plans still have child descriptors/locking overhead, but default-policy
JDBC time remained approximately flat over the measured range. PostgreSQL chooses
the normal custom/generic policy; the library changes neither driver thresholds nor
session plan policy.

First execution after attach/detach of an empty successor was 12.4/12.1 ms for the
plain reference versus 0.96/0.81 ms pruned; compacted was 12.5/12.2 versus 1.16/0.86 ms.
The same named handles remained usable. This DDL probe detaches only a fixture's
empty prepared child; production reclamation/recovery is validated separately.
Whole-reader allocations were approximately 291 KB over sixteen calls for both
paths; there is no material JVM allocation reduction to claim. The complete plan
profile generated 30.0 MB WAL, principally fixture creation and append.

## Durable delivery during rotation and reclamation

Each path used a fresh, equivalent 256-child non-compacted topic. Two publisher
workers had independent logical partitions, 256-record batches and 256-byte values.
Two public group consumers polled at most 64 records and explicitly committed each
batch. An eight-connection pool also served membership maintenance and DDL. Each
case warmed up with 2,048 acknowledged records, then published and acknowledged
65,536 measured records. One rotation and one old-window reclamation started while
publishing continued. Identity, exact partition offsets, duplicate acknowledgement
detection and final durable group positions were checked.

| Measurement | Reference raw SQL | Pruned raw SQL |
| --- | ---: | ---: |
| Complete delivery including drain, s | 6.015 | 2.834 |
| Successfully acknowledged records/s over that interval | 10,896 | 23,125 |
| Publication phase, s | 0.520 | 0.382 |
| Acknowledged when publication ended | 3,648 | 5,568 |
| Subsequent drain, s | 5.495 | 2.452 |
| JDBC read execution mean, ms | 7.239 | 2.353 |
| DDL/reclamation elapsed, ms | 73.3 | 39.8 |
| Measured WAL, MB | 30.820 | 30.833 |
| Sampled peak borrowed connections | 5 | 5 |
| JVM allocation including harness, MB | 166.9 | 158.7 |
| JVM GC, ms | 2 | 0 |

Both paths completed 1,024 nonempty acknowledgement batches; measured statement
counts were 13,327/13,322 and commits 2,307/2,306, with small empty-poll differences.
The improvement comes from less database read work, not fewer acknowledgements or
weaker fencing. The whole profile generated 93.7 MB WAL including both fixtures and
warmup. Stage times include network/lock waits, overlap across threads, and are not
PostgreSQL CPU measurements.

The observed 2.12× end-to-end improvement is a finite delivery result. Most records
were drained after publishers stopped; neither case demonstrates a stable offered
rate, maintained compaction capacity or indefinite operation. Runs were sequential
and JVM/cache state may differ despite warmup. Poll size 64 deliberately exposes
poll overhead and is not the throughput-oriented 8,192-record operating point from
the sustained profiles. No unrelated capacity suite was rerun.

## Correctness and limits

Ten focused integration tests cover sealing equality, sparse offsets, empty logical
partitions/windows, missing boundaries, rollback, rotation between bound and read,
frontier publication between snapshots, old surviving base records, pending detach,
metadata pruning, deletion-qualified bootstrap and retention-floor fencing. They
also inspect actual custom/generic prepared plans. The complete durable build passed
15 unit and 437 integration tests without failures or skips.

The lower bound is intentionally conservative. Missing boundaries, an earlier
observed frontier or a cursor requiring older history can retain additional child
plans. Only the raw log is pruned; base records retain their cursor/frontier predicates.
Bounds are not cached across polls or application processing. Physical child counts,
catalog growth, DDL across many sessions and large relevant replay ranges remain
operational considerations. This work does not qualify thousands of attached
children, larger keyspaces, remote PostgreSQL, or long-run maintained capacity, and
does not justify changing the rotation threshold or storage architecture.
