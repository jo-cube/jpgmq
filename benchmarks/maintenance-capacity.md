# Compacted maintenance capacity and metadata lifecycle

Observed 2026-11-12: Apple M4 / 24 GiB, Docker VM 10 CPUs / 7.75 GiB,
PostgreSQL 18.6 Alpine 3.24, Temurin 25.0.4, Kotlin 2.4.21, Gradle 9.7.1,
pgJDBC 42.7.14. Benchmark heap 512 MiB. This extends the
[foreground study](sustained.md); 225k/s foreground delivery is not maintained capacity.

## Method and bounded experiments

The existing `acceptanceBenchmark` accepts `steady capacity RATE SECONDS [KEYS]`.
Rates are 20–80k/s, measurement is 15–90 seconds, and warmup is 15 seconds.
Total admissions are capped below 5.01 million; WAL and relation guards stop a run
at 4 GiB each (earlier calibration guards were stricter). Cases run sequentially.
The offered rate is intentional: stage timings and backlog determine the next point.
No historical producer/read benchmark matrix was rerun.

Eight logical partitions, two async publishers, two group members, two competing
`Jpgmq.start` handles and twelve pre-opened Hikari connections are shared. Publishers
use 1,024-record / 8-MiB batches and 250-ms linger; polls allow 8,192 records / 8 MiB.
Values contain deterministic incompressible 256-byte data, eight-byte keys and an
identity header. Both writers contend on the same keyspace/partitions; this differs
from the independent partition affinity used for the foreground ceiling. Recurring
tombstones and resurrection exercise expiration. Retention is two seconds; rotation
uses normal 64-MiB / one-hour policy, without aging timestamps or forcing DDL.
The 65,536-record acknowledgement credit window bounds admission, not compaction lag.

All rates use **one common interval**, excluding warmup and final drainage. Frontiers
are sampled adjacent to the count boundaries; a job can straddle them. This fixture
has dense source offsets, so frontier delta counts folded source records here; in
general it measures offsets, including gaps. Sealed deficit excludes the active
window and oscillates naturally with sealing and minimum retention. Comparing only
start/end values is insufficient: retained per-second traces show the intervening
trend. No post-publication drain is counted as sustained capacity.

Identity, binary metadata, partition ordering, receipts and successful durable commits
are checked. A final explicit empty-state bootstrap matches latest successfully
published live state. Superseded history is allowed to disappear. Whole-JVM CPU,
allocation/GC, pool waits, prepared-statement stages, server-time maintenance work,
LSN deltas and relation statistics are sampled. SQL timings include network/lock
waits; they are not CPU profiles. PostgreSQL tuple estimates can lag. WAL is
cluster-wide, including metadata, full-page images and vacuum.

```sh
# Select relevant exploration points; tmpfs avoids host relation/WAL writes.
docker compose up -d --wait
./gradlew acceptanceBenchmark --args='steady capacity 40000 30' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady capacity 80000 30' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady capacity 80000 30 16384' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady capacity 60000 45 16384' --warning-mode fail
docker compose down --volumes

# One representative durable confirmation, then complete correctness validation.
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew acceptanceBenchmark --args='steady capacity 40000 90 16384' --warning-mode fail
./gradlew clean build compileBenchmarkKotlin acceptanceExample --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Both media keep `fsync`, `synchronous_commit`, and `full_page_writes` on; tmpfs
numbers do not measure durable host storage. Work uses ordinary schema-owner
privileges; administrator credentials only manage disposable fixtures. Outputs under
`build/sustained` must be preserved before `clean`. Selected
[results](maintenance-capacity-results.json), [timelines](maintenance-capacity-timeline.csv)
and [plans](maintenance-capacity-plans.txt) are retained here. The before-change point
used the M22 engine with the new measurement harness; current commands run the new
engine. No compatibility mode is retained solely to reproduce an old implementation.

## Operating points

| Medium / engine | Keys | Phase s | Published/s | Ack/s | Folded offsets/s | Sealed deficit start → end | Ack p99 ms |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| Tmpfs, M22 1,000-record jobs | 1,024 | 30 | 40,027 | 40,027 | 27,461 | 435,856 → 775,040 | 121 |
| Tmpfs, 10,000-record jobs + pruning | 1,024 | 30 | 39,988 | 39,988 | 35,348 | 0 → 210,944 | 125 |
| Tmpfs, new engine | 1,024 | 30 | 80,013 | 79,842 | 87,588 | 504,544 → 196,320 | 133 |
| Tmpfs, new engine | 16,384 | 30 | 80,007 | 79,905 | 71,826 | 775,632 → 934,128 | 135 |
| Tmpfs, new engine | 16,384 | 45 | 59,996 | 60,018 | 65,887 | 399,312 → 178,176 | 124 |
| **Durable, new engine** | **16,384** | **90** | **40,010** | **39,998** | **40,169** | **218,112 → 167,936** | **124** |

The 40k/s calibration exposed persistent accumulation with 1,000-record jobs.
Larger jobs caught up earlier during warmup and then cycled with window eligibility;
their phase's 35k/s frontier rate is therefore not maximum compaction capacity.
At 80k/s the small hot keyspace maintained bounded oscillating backlog during the
observed phase. With 16× more keys, 80k/s accumulated work and is **not qualified**.
The adaptive 60k/s trial decreased backlog, reclaimed fifteen windows during writing,
and acknowledged all 3,604,480 inputs by the end of separate drainage.

The durable 40k/s run acknowledged 3,600,384 records during the phase, independently
of its final drain. It reclaimed **nineteen windows**, applied 798,720 key winners,
expired 15,376 tombstones and removed 162 obsolete metadata rows while publication
continued. Source deficit finished below its starting point; foreground backlog
never exceeded 5,120 sampled offsets. A final bootstrap matched the live keyspace.
These are bounded operating points: 3× the former offered rate in the larger-keyspace
tmpfs trial, and 2× on durable storage with 16× the keys. They are not an indefinite
capacity guarantee or proof that 80k/s works for every key distribution.

## Bottlenecks and retained improvement

A job previously selected at most 1,000 source records even when far below its
8-MiB budget. In the matched 40k/s calibration, about 844 preparations / 843 compact
calls consumed 16.17 compaction seconds; selection itself took 2.78 seconds. Raising
the cap to **10,000**, with the same byte bound and atomic protocol, reduced preparations
to 128 and compaction time to 4.33 seconds. Applied winners fell from 107,464 to
16,384 while more source offsets were folded: fewer repeated base replacements.
Phase WAL fell from 684 to 597 MB. This is a combined implementation observation,
including new small pruning work and different window-phase alignment, not an isolated
maximum-throughput estimate.

In the 60k/s larger-keyspace case, candidate insertion took 9.56 summed seconds,
selection 6.04, base delete/insert 2.10/2.49 and complete compaction 26.76 seconds
within the 45-second phase. Coordination/connection setup and fixed statements still
matter, but no pool starvation was observed. Input sizing keeps payloads bounded
before sorting full keys; the diagnostic plan selects 10,000 rows and performs indexed
key lookups. The metadata prefix plan selects 1,000 rows through its existing primary
key (17 buffer hits, 0.091-ms execution on the small fixture).

A candidate normalization experiment removed redundant partition/window columns and
two foreign keys. Candidate insertion became cheaper, but later base/candidate costs
regressed and total frontier progress did not improve. A header-join variant also
failed to improve the total. **Both were removed**: final candidates retain the original
schema/FKs and publication SQL. Vacuum, statistics and plan sensitivity were not fully
isolated. Retained diagnostic results record the rejection; no speculative indexes,
planner settings, extra workers or candidate compatibility code were added. One
experimental DELETE plan ran inside its normal transaction in warmup; that diagnostic
code was removed. Current benchmarking only runs a read-only source EXPLAIN after work.

The scheduler still renews/fences before each job and yields between jobs at eight
jobs, 32 MiB or 250 ms. Time/byte limits are soft between-job budgets; a single job can
exceed them. Publication remains control → source window → frontier in one transaction.
No producer, reader, group ownership, bootstrap or tombstone protocol changed.

## Metadata lifecycle and recovery

[Bounded pruning](../docs/maintenance.md#metadata-lifecycle) removes only reclaimed,
unreferenced historical windows older than the active predecessor. It removes at
most 1,000 boundary rows and one window per transaction, using `SKIP LOCKED`.
Active/prepared/sealed/reclaiming state, predecessor ends, latest compaction identity
and candidate references remain. Existing active-window/job counters classify old
retries, so no new watermark, table, index or authority model is needed.

The durable trace retained at most 24 sealing-end rows, despite nineteen physical
reclamations during the phase; it started and ended with 16. Retained reclaimed rows
were normally zero or one rather than growing with every window. Cumulative reclaim
progress comes from the work counter, not that shrinking gauge. Current-job staging
is bounded; real unfinished source backlog and application-created topics/groups are
not obsolete metadata. Pruning never changes replay floors, deletion history, group
progress, bootstrap validity or record contents.

Tests cover partial cleanup of 2,001 partition ends, rollback, own-role backend loss,
concurrent cleanup, lost commit replies, stale preparers and a stale DDL guard whose
completed target disappears before it resumes. They preserve current published retry
identity, old live values and tombstones, bootstrap replay, idle-window detection,
unrelated topics, lease expiry/pinned transactions and replacement generations.

`V2__bounded_compaction_batches.sql` changes only the job check constraint. V1 is
unchanged. Migration tests preserve ready jobs and populated bases and inject failure
between constraint drop/recreation, proving transactional rollback and retry. Startup
locks/scans the small per-topic control table, never the retained keyspace/log. All
workers must stop for migration under the existing no-mixed-version policy.

## Resource observations and limits

| Case | Phase WAL MB | JVM CPU s | Whole-JVM allocated GB | GC ms | Peak borrowed |
| --- | ---: | ---: | ---: | ---: | ---: |
| Tmpfs 80k/s, 1,024 keys | 1,275 | 9.5 | 8.38 | 28 | See results |
| Tmpfs 60k/s, 16,384 keys | 2,143 | 18.4 | 9.72 | 51 | 6 |
| Durable 40k/s, 16,384 keys | 2,549 | 26.0 | 12.60 | 68 | 6 |

The durable case had 28 sampled JVM threads, heap below 380 MB, no sampled pool
waiter, and 3.35-ms maximum acquisition time. One coarse active Docker sample showed
28% CPU (100% = one core) and 268 MiB reported memory; this is not a CPU profile.
One sampled lock waiter and a 609-ms sampled transaction age did not prevent progress;
coarse sampling misses shorter contention. Whole-JVM allocation includes validation,
JDBC and telemetry. WAL includes background work and is not a fixed per-message cost.

Retained relation storage peaked at 480 MB and ended at 368 MB versus 217 MB initially.
The base heap grew from 31 to 188 MB. Default autovacuum reduced estimated base dead
tuples near 60 seconds; heap stayed near 162 MB through another ~30 seconds of updates,
then grew again. This demonstrates partial space reuse, **not bounded long-run bloat**
or physical file shrinkage. Source reclamation removes files; ordinary vacuum reuses
base space. Multiple vacuum/checkpoint cycles, larger values/TOAST, larger keyspaces,
partition skew and production networking/storage remain unqualified.

All write-heavy exploration used tmpfs. The single durable confirmation and full
correctness validation used an ordinary disk-backed volume without relaxed durability.
No extension, privileged monitoring, tuning or external service is required. Useful
Gradle/Docker caches are preserved and disposable fixtures/resources are removed.
Durable container block writes were about **8.22 GB**, including initialization, the
measurement and full/focused validation; this differs from phase WAL and SSD wear.

## Validation and next work

The clean JDK 25 build, **15 unit tests and 428 integration tests**, and executable
public lifecycle example passed with zero failures/skips. A follow-up run passed all
eight metadata tests after strengthening old-tombstone replay coverage. Packaged SQL is V1 plus V2;
all packaged classes have Java 25 major version 69. Existing bootstrap expiration,
atomic publication, replay/gaps, fenced progress, interrupted detach, lease takeover,
cancellation and pooled cleanup tests remain. No dependency or public API changed.

Next, qualify several maintenance/vacuum cycles on production-like storage, then
profile candidate persistence and plan/heap sensitivity before attempting another
structural optimization. The current evidence supports bounded obsolete metadata and
source backlog at the reported points; it does not establish an unlimited-duration
storage or maximum-throughput guarantee.
