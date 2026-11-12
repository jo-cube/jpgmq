# Compacted storage amplification

The production implementation is unchanged. Ordinary vacuum reclaimed space for
reuse in every measured churn cycle. A benchmark-only MERGE alternative did not
materially improve complete compaction and increased publication WAL, so it was
rejected. These observations do not establish an indefinite steady state at 40K/s.

## Review and experiment controls

Reviewed and committed the preceding maintenance changes as `cf18357`: 10,000-record /
8 MiB source bounds, atomic base/frontier publication, source-window fencing,
maintenance renewal between jobs, recoverable identities and bounded metadata pruning.
The time/byte maintenance-pass budgets are checked between jobs; they cannot interrupt
one oversized job. Pruning preserves the current job/candidate references and active
window predecessor. V2 relaxes a control-row CHECK and follows V1 on fresh installs;
it neither scans nor rewrites per-topic bases. Focused compaction, migration,
maintenance and pruning tests passed before committing.

Recorded 2026-11-12: Apple M4 / 24 GiB, macOS 26.5.1, Docker engine 29.7.2,
Compose 5.3.1; Linux ARM64 VM, 10 vCPUs / 7.75 GiB. PostgreSQL 18.6 Alpine 3.24,
Temurin 25.0.4, Gradle 9.7.1, Kotlin 2.4.21, pgJDBC 42.7.14. Benchmark JVM heap
512 MiB. Work runs through HikariCP using an ordinary schema owner. No extension,
server tuning or relation-local settings were added. `fsync`, `synchronous_commit`
and `full_page_writes` stayed on. Shared buffers were 128 MB; default autovacuum
naptime 1 minute, vacuum threshold 50, scale factor 0.2 and cost delay 2 ms.

Three deliberately bounded experiments answered different questions:

| Experiment | Medium | Work / hard guards |
| --- | --- | --- |
| Mutation comparison, 256 B and 8 KiB values | tmpfs | Two variants; each 4,096 keys, 4 partitions, three 8,192-record waves; 1.5 GiB WAL / 768 MiB retained relations per invocation |
| Automatic churn and vacuum cycles | tmpfs | 20K/s, 16,384 keys, 8 partitions, 15 s warmup + 180 s measurement; 4M records / 4 GiB WAL / 1 GiB retained relations |
| Production TOAST confirmation | Disk-backed volume | One variant, 24,576 records, same small three-wave fixture; no sustained-capacity claim |

Guards are checked at job/wave or monitor boundaries, so an individual operation
can exceed a budget before the check stops the run. No unrelated historical
benchmark suites were rerun. Tmpfs retains PostgreSQL's WAL/transaction protocol
but its storage is volatile; its timings are not disk-backed durability results.

Reproduce on the reserved Compose project, keeping media explicit:

```sh
docker compose up -d --wait
./gradlew acceptanceBenchmark --args='storage small' --warning-mode fail
./gradlew acceptanceBenchmark --args='storage toast' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady amplification' --warning-mode fail
docker compose down --volumes
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew acceptanceBenchmark --args='storage toast-baseline' --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The small probes explicitly rotate/fold/reclaim, then perform an ordinary diagnostic
`VACUUM (ANALYZE)` after wave 1, before wave 2. This isolates page reuse and is not
an automatic-maintenance policy. Wave 1 deletes 1/16 of keys; wave 2 resurrects them.
All changed payload bytes, latest offsets, binary keys and partition ordering are
verified after each wave. The automatic run uses unchanged embedded maintenance,
two async publishers / two consumer members, pool 12, 1,024-record producer batches,
8,192-record polls, 8 MiB budgets and 250 ms producer linger. It validates publication
and acknowledgement identities and a final explicit bootstrap.

## Base growth and reuse

Sizes below are decimal MB. Exact samples, individual indexes and tuple estimates
are in [results](storage-amplification-results.json); the
[timeline](storage-amplification-timeline.csv) also records per-partition ends,
acknowledgements and frontiers.

| Automatic run second | Logical bytes MB | Base heap MB | Index MB | Estimated dead | Base autovacuums |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 30 | 4.70 | 36.2 | 5.5 | 81,920 | 0 |
| 61 | 4.56 | 91.6 | 10.8 | 229,888 | 0 |
| 71 | 4.70 | 104.2 | 11.9 | 0 | 1 |
| 112 | 4.70 | 104.2 | 12.6 | 195,584 | 1 |
| 132 | 4.70 | 115.9 | 14.5 | 16,292 | 2 |
| 173 | 4.70 | 115.9 | 14.5 | 208,804 | 2 |
| 193 | 3.68 | 94.8 | 14.5 | 10,240 | 3 |

Publishing continued through approximately second 195. After the first vacuum,
successive changed rows usually all occupied pages below the previous heap-file
high-water mark: for example 15,384/15,384 at second 81 and 16,384/16,384 at 173.
These counts compare offsets per partition, excluding unchanged rows. Together
with flat file lengths they demonstrate physical reuse, rather than merely a fall
in estimated dead tuples. The final heap decrease is consistent with ordinary
vacuum truncating empty tail pages; no FULL vacuum or manual vacuum ran here.
Index growth slowed to a measured 14.5 MB plateau during the last minute. The
largest index was the offset primary key (10.5 MB); digest lookup was 2.34 MB and
tombstone-age index 1.54 MB. Small values needed no material TOAST allocation.

Live state remained at or below 16,384 keys, with approximately 3.7–4.7 MB of key,
value and encoded-header bytes. Estimates lag short transactions; the exact
key/byte/page diagnostics use brief read-only REPEATABLE READ transactions,
never retained over a wait. The twenty diagnostics cost 0.836 s in aggregate.

This is ordinary MVCC churn: dead versions remain until vacuum makes them reusable;
VACUUM generally reuses space without shrinking the relation. The indexed logical
offset changes on replacement, so switching to UPDATE cannot generally obtain HOT
updates. See PostgreSQL's [vacuum](https://www.postgresql.org/docs/18/routine-vacuuming.html)
and [HOT](https://www.postgresql.org/docs/18/storage-hot.html) contracts.

The preceding 90-second 40K/s run's 31→188 MB growth is compatible with this mechanism.
Here about 4,824 base winners/s were applied; one minute of roughly 400-byte tuple
churn alone is about 116 MB. That is an explanatory scale estimate, not a space
formula or proof that the faster workload stabilizes. Long snapshots, larger
keyspaces, skew, slower disks or delayed autovacuum can materially increase the
high-water mark. Only three automatic vacuum cycles were observed.

The disk-backed 8 KiB confirmation separated TOAST from the heap:

| Production probe | Live logical MB | Heap MB | Index MB | TOAST incl. index MB |
| --- | ---: | ---: | ---: | ---: |
| First fold | 33.68 | 1.16 | 0.75 | 70.21 |
| Second fold, before vacuum | 31.58 | 2.26 | 1.06 | 133.82 |
| Diagnostic vacuum | 31.58 | 2.26 | 1.06 | 133.82 |
| Third fold | 33.68 | 2.26 | 1.32 | 134.75 |

All 4,096 final changed rows reused the previous heap range. TOAST grew only
0.93 MB after vacuum despite replacing another roughly 34 MB of live payloads;
its dead-tuple estimate fell from 53,770 to zero at vacuum. Intermediate versions
within byte-bounded jobs explain why even the first fold retains more TOAST than
the final live keyspace. The probes show reuse, not a permanent TOAST/index bound.

## Phase costs and candidate persistence

Each new standalone job performs three explicit transactions (claim, persist-ready,
publish) and an auto-commit source-selection statement, borrowing four connections
sequentially. The measured jobs issued 16 statements each, excluding monitoring,
diagnostic EXPLAIN and subsequent physical cleanup. Preparation never holds the
publication locks while selecting source winners. Source sizing and latest-key
selection are one SQL execution; JDBC timing cannot separate their CPU from I/O.

| Accumulated seconds | tmpfs 256 B, 12 jobs | Disk 8 KiB, 35 jobs |
| --- | ---: | ---: |
| Complete prepare | 0.298 | 0.664 |
| Complete publish | 0.094 | 1.425 |
| Range acquisition SQL | 0.0085 | 0.0182 |
| Source sizing / latest-key selection SQL | 0.0362 | 0.0500 |
| Candidate persistence SQL | 0.1978 | 0.4005 |
| Base delete / insert SQL | 0.0279 / 0.0394 | 0.1764 / 1.0703 |
| Frontier / published marker SQL | 0.0045 / 0.0036 | 0.0109 / 0.0105 |
| Candidate cleanup SQL | 0.0068 | 0.0222 |
| Explicit commits | 0.0124 | 0.1687 |
| Physical reclaim + metadata pruning | 0.0339 | 0.0391 |

SQL/commit rows are components of prepare/publish, not additive to them. Controller,
frontier validation, ready-state writes and remaining statements are retained in
the machine-readable results. The 8 MiB limit requires 35 jobs and persists 24,242
intermediate winners for 24,576 source records; 256 B inputs need only 12 jobs and
12,288 winners. This is workload-dependent copying, not just the final key count.
Disk preparation/publication generated 6.04 / 227.21 MB WAL; the complete probe
generated 456.89 MB including append, aborted diagnostic and cleanup work.
LSN deltas are cluster-wide and include background/checkpoint effects; they are
not isolated WAL accounting for one SQL statement. Cache/FPI differences also
prevent treating the separate disk and tmpfs runs as a media-speed comparison.

The [actual plans](storage-amplification-plans.txt) show indexed source acquisition,
bounded in-memory sorts and indexed payload fetches (8 KiB diagnostic: 2.030 ms,
4,129 shared hits). A 1,024-row candidate INSERT took 16.071 ms on tmpfs: its three
per-row referential-integrity triggers consumed 14.841 ms, about 92%. The durable
diagnostic was similar (14.897 / 16.700 ms). The executor itself generated about
192–210 KB WAL, without copying payloads into candidates. This is evidence of
database constraint work, not proof of CPU saturation or a disk bottleneck.

EXPLAIN INSERT was rolled back after temporarily replacing the same candidate rows;
it contributes diagnostic WAL but does not change published data. Source EXPLAIN
was read-only. Both were outside timed compaction phases. Prior candidate-column /
foreign-key-removal experiments were not repeated: their whole-operation benefit
was unconvincing. All integrity checks remain.

## Rejected alternative and operational result

The only alternative used MERGE to update matching exact binary keys and insert
new ones under the existing publication transaction. It changed no source records,
offsets or metadata protocol. See PostgreSQL [MERGE](https://www.postgresql.org/docs/18/sql-merge.html).
The adapter exists only in the benchmark source set and is excluded from the JAR.

| tmpfs case | DELETE + INSERT total s | MERGE total s | Publication WAL MB, original → MERGE |
| --- | ---: | ---: | ---: |
| 256 B | 0.392 | 0.375 | 7.79 → 7.98 |
| 8 KiB | 2.047 | 1.968 | 255.55 → 261.40 |

About 4% total-time variation with 2–3% more publication WAL, essentially identical
heap/TOAST reuse and additional SQL complexity is insufficient to retain a
production optimization. These short paired probes alternate variant order per
wave but are not confidence intervals or a sustained throughput comparison.

The automatic run published 20,001/s and durably acknowledged 20,007/s over the
same 180.011-second interval; the small difference drained an existing 1,024-record
backlog. Final total 3,903,488 publications/acknowledgements matched; final drain
was 0.093 s. Sampled foreground backlog never exceeded 2,048, sealed-window deficit
237,568 and outstanding sealed windows one. Frontiers reached 3,735,552 total
offsets and sealed deficit returned to zero while publishing continued. Maintenance
applied 868,352 winners, reclaimed 18 windows, pruned 153 metadata rows and expired
17,504 tombstones in the measurement interval. This supports bounded behavior at
the tested offered rate, not saturation capacity.

Candidate persistence consumed 9.84 s, source selection 7.13 s and base mutation
5.46 s of 29.15 s accumulated compaction operation time. Controller locking took
0.35 s; no pool waiters were sampled (peak borrowed 5 of 12). Maximum sampled
transaction age was 31 ms. Whole-JVM CPU was 28.77 s, allocation 12.80 GB, GC time
94 ms and sampled heap peak 380 MB. These include harness/telemetry costs. Ack
p50/p95/p99 were 65.9/116.3/124.2 ms. Measured WAL was 2.607 GB; retained schema
space peaked at 331 MB, with no assertion that files should shrink after every job.

## Validation and limits

`./gradlew clean build compileBenchmarkKotlin acceptanceExample --warning-mode fail`
passed: 15 unit tests, 428 integration tests, no failures/skips, and the public
lifecycle example. Existing rollback, ambiguous-outcome, binary-collision,
bootstrap, deletion-history, pruning, fencing and interrupted-detach tests remain
unchanged. Packaged migrations are V1 and V2; all 116 production classes target
Java 25 (major 69). No production code, API, dependency or migration changed.

Before cleanup there were no disposable jpgmq databases or roles. The durable
container reported 3.45 GB block writes for the small TOAST probe plus complete
suite, below the 6 GiB session budget. Both exploratory and durable Compose
containers, their network and disposable volume were removed; caches were retained.

No custom vacuum policy, fillfactor, new index or worker pool is justified by these
results. A longer higher-rate durable study remains useful before making a
long-term storage-capacity claim. The next performance investigation should target
candidate persistence only with a materially different, recoverable protocol and
whole-operation evidence; removing constraints to win one statement is insufficient.
