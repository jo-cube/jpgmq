# Bounded end-to-end acceptance

Observed 2026-11-12 on Apple M4 (Mac16,13), 24 GiB RAM, macOS ARM64;
Docker engine 29.7.2, Compose 5.3.1, VM allocation 10 CPUs / 7.75 GiB.
Temurin 25.0.4, Gradle 9.7.1, Kotlin 2.4.21, pgJDBC 42.7.14; benchmark heap 512 MiB.
PostgreSQL 18.6 Alpine 3.24 used a disposable **disk-backed** Compose volume.
`fsync`, `synchronous_commit`, and `full_page_writes` remained on, with ordinary
PostgreSQL autovacuum/checkpoint behavior. No extensions, tuning or privileged
application/monitoring role were used. Administrators only create/drop test fixtures.

These observations qualify specific bounded operating points. They do **not**
establish maximum sustained capacity, indefinite stability, an SLA, or production
network/storage behavior. Short saturation bursts and a paced two-minute soak are
reported separately. Each operating point was measured once, not as a statistical
comparison of latency distributions.

## Reproduce

```sh
# Optional small exploration; its throughput is not a durable baseline.
docker compose up -d --wait
./gradlew acceptanceBenchmark --args=calibrate --warning-mode fail
docker compose down --volumes

# Use one durable environment for the selected profiles and correctness validation.
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew acceptanceBenchmark --args=capacity --warning-mode fail
./gradlew acceptanceBenchmark --args=read-batch --warning-mode fail
./gradlew acceptanceBenchmark --args=maintenance --warning-mode fail
./gradlew acceptanceBenchmark --args=soak --warning-mode fail
./gradlew acceptanceBenchmark --args=default-poll --warning-mode fail
./gradlew clean build compileBenchmarkKotlin acceptanceExample --warning-mode fail
python3 scripts/validate-agent.py
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Run profiles sequentially: WAL deltas are cluster-wide. Always clean up after failure.
Each profile creates/drops isolated databases and ordinary owners, uses one common
32,768-record warmup excluded from timings, and writes JSON under `build/acceptance/`.
`clean` removes those outputs. The reviewed compact [results](acceptance-results.json)
and [five-second timelines](acceptance-timeline.csv) are retained here. Do not rerun
all historical benchmarks to reproduce an unrelated change.

## Workload and measurement

Two producers and two members of one consumer group share eight logical partitions.
A fixed HikariCP 7.1.0 pool has **12 pre-opened connections**, two-second acquisition
and one-second validation timeouts. Two `Jpgmq.start` handles compete in maintenance
cases, using production scheduling, 64-MiB/hour rotation and normal PostgreSQL locks.
No timestamp aging, forced rotations, manual vacuum or shortened scheduler cadence
is used. Finite topic retention is five seconds to observe reclamation within the
bounded run; it is an application policy, not a recommended production duration.

Synchronous batches and async maximum batches contain 256 records. Async keeps its
1-MiB batch, 10-ms linger, 4,096-record/8-MiB buffer limits; at most one connection
per producer is in flight. An outstanding-receipt deque is capped at 4,096 per writer;
there is no coroutine per record. Keys are eight bytes, an application header carries
an eight-byte identity, and values include an identity plus deterministic incompressible
bytes. The 8-KiB values exercise TOAST. Buffers remain stable through completion.
An in-memory metrics SDK with unsampled tracing observes batch occupancy; trace
propagation overhead is included. No exporter or per-record span is used.

Unpaced writers run until a record cap or ten seconds, whichever comes first.
They can saturate delivery: publishing outran acknowledgement and created substantial
backlog. The caps intentionally end these trials after roughly one second, limiting
writes. Their achieved rates are **burst throughput**, not stable throughput. Paced
runs schedule fixed arrival times and include late submission/backpressure in latency.

Offered and confirmed publication rates use the common interval from gate release
through the last confirmed publication; all offered inputs succeeded, so those rates
coincide. End-to-end rate uses the later of publication completion and the **last
successful durable acknowledgement**, including drain time. Delivery without a successful
commit is never counted as completed. Latencies run from record offering (scheduled
arrival for paced work) through successful consumer commit, including processing and
backpressure. Setup, warmup and post-run maintenance observation are excluded from
throughput/latency; resource/WAL totals also include post-run observation and final
bootstrap validation where applicable.

Every received record's identity, binary contents, partition and increasing offset
are checked. Successful receipts are matched to acknowledged offsets. Non-compacted
runs require every published identity to be acknowledged exactly once. Compacted
runs additionally compare a fresh empty-state bootstrap with the latest acknowledged
published value per exact key. Superseded history may legitimately disappear; this
is not a historical-event delivery contract. Durable group positions must reach all
committed heads. Ambiguous failures stop the run rather than being retried.

## Short saturation bursts

All records were received and durably acknowledged; final backlog was zero.
Polls use 256 records / 1 MiB and a **10-ms idle wait**, except the final comparison.
The public default wait is 100 ms.

| Mode | Value bytes | Records | Publish/s | Acknowledge/s | Complete seconds | Ack p50 / p95 / p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- |
| Sync batch | 256 | 120,000 | 108,816 | 72,023 | 1.666 | 521.7 / 561.4 / 578.9 |
| Sync batch | 1,024 | 60,000 | 85,459 | 56,353 | 1.065 | 352.4 / 391.1 / 401.2 |
| Async | 1,024 | 60,000 | 83,258 | 55,904 | 1.073 | 418.4 / 444.3 / 451.8 |
| Async | 8,192 | 10,000 | 13,505 | 10,951 | 0.913 | 329.4 / 406.1 / 423.6 |
| Async, 1,024-record poll | 1,024 | 60,000 | 58,638 | 57,985 | 1.035 | 155.7 / 204.0 / 218.9 |

Maximum sampled backlogs were 60,416, 28,288, 29,152, 3,269 and 2,112 records,
respectively. Large burst latencies reflect queueing behind these finite bursts.
The 1-KiB poll-size comparison reduced consumer statement constructions from 2,950
to 1,416 and p99 from 452 to 219 ms. Acknowledgement throughput changed only about
4%, while publication slowed as database work interleaved differently. This supports
using existing batch controls, not changing library defaults or claiming a new hot-path
optimization. Longer replicated trials would be needed to attribute smaller differences.

Async 1-KiB batches averaged 254.2/256 records. At 8 KiB they averaged 125 records,
with 78 batches of 126 and two terminal batches of 86: the **byte budget**, not low
occupancy, bounded them. The paced large-value pair averaged about ten records per
transaction, consistent with 10-ms linger at 900 records/s per producer. Its roughly
179 transactions/s are expected time-triggered small batches, not evidence of queue
coordination overhead. `batch_shapes` records the actual transaction sizes. Count/byte
readiness and underfilled linger/final-drain batches are inferred from sizes and load;
the implementation does not expose an exclusive flush-reason event when conditions
coincide. No production hook was added solely for benchmarking.

## Automatic maintenance and stable offered rates

| Workload | Offered/s | Published / acknowledged | Acknowledge/s incl. drain | Ack p50 / p95 / p99 ms |
| --- | ---: | --- | ---: | --- |
| 8-KiB baseline, 11 s | 1,800 | 19,800 / 19,800 | 1,798.8 | 15.9 / 24.0 / 26.5 |
| Same, automatic maintenance | 1,800 | 19,800 / 19,800 | 1,798.1 | 15.5 / 23.5 / 25.9 |
| Compacted 1-KiB soak, 120 s | 1,500 | 180,000 / 180,000 | 1,499.9 | 14.1 / 22.4 / 24.9 |
| Compacted 1-KiB, default 100-ms poll, 20 s | 1,500 | 30,000 / 30,000 | 1,493.4 | 59.7 / 110.5 / 116.4 |

The paired large-value workload uses the same inputs and policy. Natural rotations
occurred around 5 and 10 seconds; the first reclamation overlapped publishing.
Two windows were reclaimed after complete seal-age retention. Retained relation storage
was 173.7 MB without maintenance versus 16.1 MB with it. WAL was 185.29 versus
185.45 MB (including coordination/cleanup). Neither a material foreground slowdown
nor pool starvation was observed at this rate. One paired observation does not show
that maintenance is free or that its latency distribution is universally equivalent.

The compacted soak uses 512 shared keys with partition-stable identity. In every
fourth key cycle, a quarter of keys receive tombstones and later cycles resurrect
them. Two writers contend on those same partitions while maintenance folds history.
One consumer restarts at 45 seconds; one maintenance handle restarts at 60 seconds.
The shared validator remains available, so this is member restart/reassignment,
not a claim that external application state survived a process crash.

All 180,000 inputs were acknowledged. One stale batch contributed 17 extra received
records, rejected before acknowledgement and replayed successfully. Final per-partition
producer ends, durable cursors and compaction frontiers were all **22,500**. A fresh
bootstrap matched all 512 final live keys. Maintenance published 192 bounded jobs,
applied 12,288 key winners, expired 157 tombstones and reclaimed three source windows.
Maximum sampled consumer backlog was 90 records and returned to zero. Each sealed
range's roughly 60,000 unfolded offsets drained before the next range accumulated;
the final 15-second quiet observation drained the last window. This establishes
progress at 1,500 records/s for this hot keyspace and observation window, not maximum
sustainable compaction throughput or large-keyspace capacity.

## Resource and storage observations

- Twelve physical pool connections were bounded; peak measured foreground/maintenance
  borrowing was four or five. The observer uses the same pool. No sampled pool waiter
  or acquisition timeout occurred. Soak mean/p95/max acquisition was 0.00030 /
  0.00063 / 2.34 ms, measured with `nanoTime` around pool acquisition. Fast-path samples
  are below ordinary network times because they do not establish new connections.
- In the soak, sampled JVM threads stayed between 20 and 28. Heap oscillated between
  about 25 and 239 MiB of a 512-MiB cap; GC time was 25 ms. Approximate whole-JVM
  allocation was 3.04 GB, including JDBC, SDK, validation and reporting allocations.
  These are not library-only allocation profiles or post-GC retained-heap measurements.
- The 10-ms soak used 561,856 consumer statement constructions / 180,000 acknowledgements
  (3.12/record). The default-wait control used 14,964 / 30,000 (0.50/record), about
  84% fewer, with p99 116 ms. Whole-JVM allocation was about 16.9 versus 12.0 kB/record;
  different maintenance work and observation lengths also affect that comparison.
  The shorter wait trades database work for latency; the public 100-ms default is
  consistent with resource-conscious consumption. No production default changed.
- Statement counters count JDBC statement objects, excluding driver transaction/setup
  messages and additional executions on reused objects. They diagnose amortization,
  not exact wire round trips. Monitoring samples are 100 ms for short trials and one
  second for the soak; storage snapshots are less frequent. The retained five-second
  timeline observed no heavyweight lock waiter and at most 7-ms transaction age in
  the soak. It can miss short waits; deterministic integration tests prove blocking,
  fencing and cancellation separately.
- Soak WAL was **303.23 MB**, measured by ordinary-role insert-LSN deltas. Relation
  storage peaked at least 94.6 MB in retained samples and ended at 7.27 MB after
  reclamation/bootstrap, including a 5.87-MB base. Cluster-wide WAL includes metadata,
  progress, full-page images, maintenance and background work, not just payloads.
- Two base autovacuum runs were observed. Dead estimates fell to zero after the first;
  the base heap stayed near 4.43 MiB through the next fold while inserts continued,
  demonstrating reuse of allocated space. It later grew to 5.10 MiB with about 3,614
  estimated dead tuples. This is ordinary MVCC/vacuum churn, not proof of bounded
  long-run bloat. Vacuum reuse differs from filesystem shrinkage; dropping a raw
  partition actually removes that relation, not necessarily Docker's host volume file.
- Three reclaimed metadata rows and 24 sealing-end rows remained. Metadata grows
  with window history and has **no pruning bound yet**. Partial maintenance indexes
  exclude reclaimed rows, but that does not remove their storage. Safe pruning needs
  its own dependency/recovery protocol; this acceptance work does not delete them.

## Failures, API and acceptance limits

`PooledLifecycleIntegrationTest` adds real-Hikari checks for exhausted capacity,
accepted async failure classified NOT_COMMITTED, fresh producer/consumer recovery,
cancellation of a publisher observed waiting on a PostgreSQL row lock, own-role
backend termination/replacement, and clean transaction settings on all reused pool
connections. Existing ambiguous-commit, stale-owner, retention/deletion gap, bootstrap
expiry, interrupted detach/FINALIZE and rollback tests remain unchanged. There are
no automatic application retries or consumer progress resets.

`./gradlew acceptanceExample` exercises the public lifecycle with a caller-managed
pool: topic creation, sync/async publishing, replay of uncommitted work after restart,
durable acknowledgement, explicit inactive-group reset, latest initialization,
empty-state bootstrap, renewal and explicit materialized-state resume. See the
[executable source](../src/benchmark/kotlin/jpgmq/AcceptanceExample.kt),
[consumer recovery](../docs/consumers.md) and [bootstrap contract](../docs/bootstrap.md).
No public API change or production correction was justified by these observations.

The clean acceptance build passed **15 unit and 415 integration tests**, plus the
executable example and all benchmark compilation. The JAR contains exactly the initial
Flyway migration and all source sets emit Java 25 bytecode. Real Java-agent sampled,
unsampled and disabled compatibility checks pass separately. There is no external
collector, logging service, exporter or privileged database dependency.

HikariCP 7.1.0 and an SLF4J-simple binding are validation/example dependencies only;
Hikari also serves the focused pool tests. Production runtime still contains no pool,
SDK, agent, exporter or logging binding. Upstream review retained compatible stable
[Kotlin](https://kotlinlang.org/docs/releases.html),
[coroutines](https://kotlinlang.org/docs/coroutines-basic-jvm.html),
[Flyway](https://documentation.red-gate.com/fd/release-notes-for-flyway-engine-179732572.html),
[pgJDBC](https://jdbc.postgresql.org/download/),
[SLF4J](https://www.slf4j.org/news.html),
[OpenTelemetry](https://opentelemetry.io/docs/languages/java/intro/) and
[HikariCP](https://github.com/brettwooldridge/HikariCP) versions. The tested Gradle
wrapper was retained despite newer releases; no compatibility issue justified churn.

Before sizing a production deployment, validate longer pool-backed operation with
its own keyspace, network, storage, checkpoints, vacuum and failure/recovery policy.
This short single-host study does not establish failover behavior, maximum sustainable
capacity, indefinite memory/storage bounds, or exactly-once external processing.
