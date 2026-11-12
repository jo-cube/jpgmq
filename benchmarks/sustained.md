# Sustained delivery and batching

Observed 2026-11-12 on Apple M4 (Mac16,13), 24 GiB RAM, macOS ARM64;
Docker engine 29.7.2, Compose 5.3.1, 10-CPU / 7.75-GiB VM. Temurin 25.0.4,
Gradle 9.7.1, Kotlin 2.4.21, PostgreSQL 18.6 Alpine 3.24, pgJDBC 42.7.14.
Benchmark JVM heap: 512 MiB. These are finite operating-point observations, not
indefinite capacity, SLAs, or production network/storage guarantees.

## Method

The existing acceptance harness accepts `steady` profiles; no new framework or
production dependency is involved. Every case uses a fresh disposable database,
an ordinary schema owner, eight logical partitions, two publishers and two group
members, and a fixed HikariCP pool of 12 pre-opened connections. The four-worker
comparison uses four publishers and four members. An in-memory metrics SDK with
unsampled tracing includes instrumentation costs without external exporters.

Producers are **unpaced**, except explicitly rate-limited maintenance cases. A
closed-loop acknowledgement credit window bounds outstanding logical offsets to
65,536 records or approximately 64 MiB of values, whichever is smaller. This is
backpressure, not a low offered-rate target: the default consumer saturates that
window. Credit acquisition time is measured separately from admission and offering.
Each worker has at most one publishing connection; async receipts are bounded to
4,096 per worker and payloads remain stable until completion. Consumers process
and explicitly commit one batch at a time without simulated application work.

Warmup and measurement share the same uninterrupted stream. Publication, delivery,
and successful durable acknowledgement counts use **one common wall-clock interval**;
publication is counted immediately after JDBC commit acknowledgement rather than
later receipt collection. In-flight batches may straddle phase boundaries. A small
rate difference can reflect backlog change, not loss. Position/storage snapshots
are adjacent statements and may differ by a batch from the exact count boundary.
After measurement, admission stops and backlog drains; drain time and final counts
are reported separately and never used to inflate the measured acknowledgement rate.
Latency is offering-to-successful-consumer-commit for records acknowledged during
the interval, including any warmup records still pending. It excludes time waiting
for benchmark credits, which is reported separately. No ambiguous outcome is retried.

Every delivery checks identity, key, partition, increasing offset, value length and
identity/tail bytes; one in 64 bodies is checked completely. Each receipt is matched
to the acknowledged offset. Non-compacted cases require every offered identity to
be published and durably acknowledged exactly once, and all final cursors equal
producer ends. Compacted cases additionally compare a fresh empty-state bootstrap
to the latest successful value per exact key. Elimination of superseded history is
valid; it is not historical-event loss. The full correctness suite separately checks
binary contents, rollback, fencing, ambiguous outcomes and cancellation.

Fixed record, relation-size and cluster-WAL budgets fail a run if exceeded; a
record cap reached before the measurement interval ends is rejected as a saturation
result. Once-per-second samples retain per-partition producer ends, durable cursors,
frontiers, backlog, relation/TOAST/index sizes, estimated tuples and autovacuum,
lock waiters, transaction age, pool borrowing/waiters and JVM heap. Raw output is
under `build/sustained/`; `clean` removes it. Reviewed compact results and timelines
are retained alongside this report. WAL is cluster-wide; run cases sequentially.

JDBC timers classify prepared statement execution (including lock/network wait),
commit, preparation and connection loans. They are **not PostgreSQL CPU profiles**:
result iteration/decoding can occur after executeQuery returns, and server EXPLAIN
costs exclude client transfer. Ownership/timeout timing combines the existing fence
with its transaction-timeout statement; it does not isolate timeout overhead. SQL
object counters exclude driver-control messages and executions on reused objects.
Stage totals from concurrent workers overlap; do not sum them as wall time.
Allocation/CPU/GC counters cover the entire benchmark JVM, SDK, JDBC and validator.
Timing percentiles sample the first bounded set of observations; totals/counts cover
all observations. See PostgreSQL [statistics](https://www.postgresql.org/docs/18/monitoring-stats.html)
and [EXPLAIN](https://www.postgresql.org/docs/18/using-explain.html).

## Reproduce selectively

```sh
# Exploration uses tmpfs; these are not durable disk-performance numbers.
docker compose up -d --wait
./gradlew acceptanceBenchmark --args='steady calibrate' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady foreground' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady poll-only' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady large-batch' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady latency' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady workers' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady stable-maintenance' --warning-mode fail
docker compose down --volumes

# Selected durable comparisons; ordinary PostgreSQL settings stay enabled.
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew acceptanceBenchmark --args='steady durable' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady durable-payloads' --warning-mode fail
./gradlew acceptanceBenchmark --args='steady disk-maintenance' --warning-mode fail
./gradlew clean build compileBenchmarkKotlin acceptanceExample --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

Run only profiles relevant to a hypothesis. Preserve outputs before `clean`.
Both environments assert `fsync=on`, `synchronous_commit=on`, `full_page_writes=on`;
tmpfs still does not measure durable host storage. Administrator credentials only
create/drop disposable fixture databases/roles; measured operations need no special
monitoring privileges, extensions or tuning. No historical benchmark suite was rerun.

## Findings

Retained [phase results](sustained-results.json) and [per-second observations](sustained-timeline.csv) support the following comparisons.

### Durable foreground operating points

All rates in this table use the same measurement interval within each row, with
warmup excluded. Record counts are independent of final drain. Batches are publishing
maximum / polling maximum; actual acknowledgement occupancy is shown separately.
No maintenance work runs in these non-compacted, unlimited-history cases.

| Mode / value | Seconds | Batch / poll | Offered/s | Published/s | Acknowledged/s | Ack p50 / p95 / p99 ms | Drain s |
| --- | ---: | ---: | ---: | ---: | ---: | --- | ---: |
| Sync / 256 B | 8.01 | 256 / 256 | 101,044 | 100,980 | 101,044 | 649 / 694 / 708 | 0.535 |
| Sync / 256 B | 20.01 | 1,024 / 8,192 | 224,784 | 224,784 | 224,861 | 29 / 42 / 56 | 0.055 |
| Async / 1 KiB | 10.02 | 1,024 / 8,192 | 104,508 | 104,406 | 104,355 | 117 / 166 / 316 | 0.108 |
| Async / 8 KiB | 10.02 | 1,024 / 8,192 | 14,001 | 13,978 | 13,953 | 448 / 653 / 747 | 0.358 |

The combined batching policy delivered **2.23×** the acknowledgement rate of the
256-record policy. This is a combined configuration comparison, not attribution
of all gain to one setting. Actual records per acknowledged batch rose from 256 to
2,076. The larger maximum does not force a full poll or delay a nonempty return.
Publisher batches remained full at 1,024. Async 1-KiB batches were all 1,024;
8-KiB batches averaged 1,022 records (129 full batches and eight of 995 within the
measurement phase). Partial readiness under the bounded byte buffer accounts for
these small departures; low occupancy is not the demonstrated bottleneck.

The tuned 256-B case published and acknowledged about **4.50 million records during
20 seconds**, with final total 4,952,064 after warmup/drain. Once-per-second backlog
stayed at or below 7,168 records; the default case saturated the 65,536-credit window.
Two publishers have disjoint partition affinity in foreground cases, avoiding shared
counter contention; this is not a claim about every writer touching all partitions.
Every final cursor reached its producer end, with all successful publication identities
matched to acknowledgements. Acknowledge rate can briefly exceed publish rate because
warmup backlog decreases. Rates did not use different denominators.

These closed-loop measurements establish delivery capacity under bounded backpressure.
They do not establish an open-loop arrival rate with unbounded admission, nor minutes
or hours at saturation. The tuned run's one-second rates varied as storage work grew;
it is not a constant-rate SLA. Unlimited-history storage intentionally kept growing.
Longer runs across multiple checkpoint/vacuum cycles and production networking remain
unqualified. The larger-value cases are ten-second operating points, not sustained
capacity claims beyond their observation windows.

### Controlled batching and latency exploration (tmpfs)

These observations guide configuration; they do not measure durable host storage.
All are unpaced except the explicit inter-poll-delay case's acknowledgement-driven
backpressure. Byte budgets were 1 MiB for the default, 8 MiB for the 1,024-record
256-B policy, and 16 MiB for large batches/values. Poll idle wait remained 100 ms.

| Case, 256-B values unless noted | Measured seconds | Publish/s | Ack/s | Ack p99 ms |
| --- | ---: | ---: | ---: | ---: |
| Sync 256 publish / 256 poll | 3.01 | 96,755 | 96,755 | 772 |
| Same publisher, poll maximum 8,192 | 6.02 | 151,295 | 151,412 | 30 |
| Sync 1,024 publish / 8,192 poll | 3.02 | 244,434 | 243,839 | 46 |
| Async 1,024, 250-ms linger | 5.02 | 242,086 | 242,697 | 74 |
| Async 4,096, 1-s linger | 3.03 | 264,558 | 269,957 | 250 |
| Same large batch, deliberately wait 1 s between polls | 8.03 | 19,899 | 19,931 | 6,401 |
| Four publisher/member pairs, async 1,024 | 3.03 | 294,956 | 294,788 | 114 |
| Async 1 KiB, 1,024 / 8,192 | 4.02 | 114,877 | 114,813 | 150 |
| Async 8 KiB, 1,024 / 8,192 | 4.05 | 13,922 | 14,175 | 653 |

The poll-only comparison isolates a substantial consumer amortization gain; larger
publishing batches then improve the combined operating point further. Four pairs
improved rate about 21% over two, with twice the foreground connection demand.
Large async batches showed a possible further gain at higher latency, but the short
single trial is insufficient to adopt a default. A one-second delay caused roughly
6.4-second p99 latency and sharply lower throughput: accepting latency alone is not
an optimization. No evidence justified a minute of buffering or any default change.
High-rate async batches fill before their maximum linger, so raising linger does
not necessarily raise actual delay. Flush causes are inferred from occupancy/load;
there is no exclusive flush-reason event when count/bytes/time conditions coincide.

### Stage and resource evidence

For the durable 256-B default, the two consumers used 16.00 summed connection-loan
seconds in 8.01 elapsed seconds: they were busy, with about 7.00 seconds in complete
fenced commit calls and 9.04 in polls. Data-query execution accounted for 3.11 seconds;
assignment/progress queries 3.06, replay validation 1.80, ownership/timeout 1.62, and
JDBC commits 3.26. These overlap the containing poll/commit times. Publishers waited
6.83 summed seconds for acknowledgement credits, demonstrating the consumer deficit.
Harness generation/validation took only 0.043/0.025 seconds; pool acquisition 0.004.

With larger batches, complete consumer commit calls fell to about 109/s across both
members versus 396/s, while throughput more than doubled. Read execution became a
larger share of consumer loan time (18.68 / 39.84 seconds); publishers spent 21.44 /
39.12 seconds on INSERT execution. This supports SQL/transaction amortization and
then data-path costs, rather than a new pool, more threads, or a fencing rewrite.
Commit outliers reached about 181 ms in the tuned durable run. This experiment did
not isolate their I/O/checkpoint cause. The 8-KiB case had nearly full async batches;
data transfer/TOAST/decoding deserve focused profiling before further code changes.

| Durable case | WAL MB during phase | Relation MB start → end | JVM CPU s | Allocated GB | GC ms |
| --- | ---: | --- | ---: | ---: | ---: |
| Sync 256-B, default batches | 405.6 | 93.5 → 450.8 | 3.39 | 2.30 | 19 |
| Sync 256-B, larger batches | 2,235.0 | 200.2 → 2,186.2 | 11.27 | 12.04 | 99 |
| Async 1 KiB | 1,529.0 | 217.5 → 1,518.5 | 4.89 | 5.81 | 34 |
| Async 8 KiB | 1,409.1 | 251.4 → 1,476.9 | 3.84 | 3.82 | 204 |

WAL per publication was approximately 502, 497, 1,461 and 10,061 bytes respectively.
Large-value WAL/TOAST is a material cost, not fixed metadata overhead. Whole-JVM
allocation per acknowledgement was about 2.84, 2.68, 5.55 and 27.36 decimal kB
respectively, including harness/telemetry/driver allocations. Sampled foreground heap stayed below 389 MB of the
512-MiB cap. There were no sampled pool waiters; borrowing peaked at six, including
membership maintenance. Acquisition wait was negligible compared with JDBC work.
The 20-second case used 19–20 JVM threads; more concurrency was not free capacity.

Three coarse Docker samples during the async payload trials observed about 116%,
121%, then 23% CPU (100% is one core), 243–258 MB reported memory in the first two,
and increasing block writes. They are not a database CPU profile or a saturation
CPU average. Container block I/O includes WAL, relation writes and fixture setup;
it differs from WAL bytes, retained data and physical SSD wear. Tmpfs exploration
avoided host relation/WAL writes; selected durable trials preserved normal settings.

### Maintenance progress and bounded backlog

The original scheduler did one ≤1,000-source-record compaction job per topic pass,
then paced claims. Under the same 30k/s compacted workload, published frontier delta
was only **74,632 offsets over 20.02 seconds**. The bounded multi-job pass advanced
**274,424 over 20.01 seconds**, about **3.68×** as much over the common interval.
Both include the initial natural seal/retention eligibility delay. Foreground
acknowledgement remained about 30k/s and p99 about 122 ms. WAL rose from 299.4 to
322.5 MB because more useful compaction work was performed. Neither 20-second case
proved storage stability at 30k/s: source backlog remained at the cutoff. Do not use
post-drain reclamation as evidence of progress during publishing.

Production change: a claimed pass may execute up to **eight existing bounded jobs**,
yielding between jobs after **250 ms or 32 MiB source bytes**. Each job still has its
own prepare/publication transactions, claim renewal and database fencing. One job
can exceed the soft time/byte budget; max job count is hard and existing timeouts
still apply. Topic pagination and at most two topic passes/cycle remain unchanged.
No schema, producer, reader, public configuration or ownership protocol changed.

The follow-up workload uses 1,024 shared keys, two writers contending on the same
logical partitions, recurring tombstones/resurrection, 256-B values, normal 64-MiB /
one-hour rotation, and two-second minimum retention. Two real `Jpgmq.start` handles
compete. The **20k/s offered rate is deliberate**, chosen below the observed maintenance
limit after unpaced foreground saturation; it is not presented as maximum capacity.

| Storage / phase | Publish/s | Ack/s | Ack p99 ms | Sealed deficit start → end | Reclaimed during phase | WAL MB |
| --- | ---: | ---: | ---: | --- | ---: | ---: |
| Tmpfs, 90.02 s after 15-s warmup | 19,998 | 19,998 | 123 | 200,704 → 163,840 | 11 | 1,102.6 |
| Durable, 45.01 s after 15-s warmup | 20,020 | 20,020 | 117 | 200,704 → 166,016 | 5 | 557.0 |

All four common-window counters—publication, delivery, acknowledgement and exclusive
cursor advancement—matched within each maintenance row. Sampled foreground backlog
never exceeded 2,048. Per-partition snapshots show frontiers advancing while publication
continues, not only after it ends. Sealed backlog oscillated across window thresholds
and decreased overall. Final bootstrap matched latest live state. The phases applied
241,344 / 133,056 key winners and expired 512 / 256 tombstones respectively; no
maintenance failure or pool waiter occurred. These are high-churn small-keyspace
operating points, not a bound for large keyspaces or arbitrary churn.

In the 105-second total tmpfs run, relation storage peaked at 247.5 MB in samples,
and the base heap grew to about 55.7 MB. Around 70 seconds, default autovacuum reduced
estimated base dead tuples from over 130k to about 11k. The heap then stayed near
55.7 MB while updates continued through the end: evidence of reuse, not filesystem
shrinkage or indefinite bounded bloat. Eleven reclaimed metadata rows and 96 boundary
rows remained; **maintenance history still grows with rotations and has no pruning
policy**. The base had one observed autovacuum; more cycles remain unqualified.
The durable shorter run reclaimed source files but ended before base autovacuum.
A sampled row-lock waiter in the longer run and short transactions (≤14 ms sampled)
did not prevent progress; once-per-second sampling can miss short contention.

The corrected backlog diagnostic uses the maximum sealed end per partition minus
its frontier. Summing every cumulative window end would double-count source history.
That obsolete field is omitted from the retained pre-change result; frontier deltas
remain comparable. Per-partition arrays are `[partition, producer end, durable next,
compaction frontier]` in the [results](sustained-results.json) and
[timeline](sustained-timeline.csv).

## Correctness changes and acceptance limits

Two deterministic regression tests stop a pass at its finishing statement to verify
its bound, remaining input and independent publisher progress; another injects a
later-job database failure and verifies earlier publications survive and a replacement
resumes. Existing fencing, lease expiry, cancellation, bootstrap, tombstone, detach
recovery and transaction tests remain in the complete suite. The README's routing
formula was corrected to unsigned Murmur3 remainder, matching the existing runtime
and golden unit tests; routing itself did not change.

No automatic producer retries, relaxed durability, new dependencies, worker framework,
SQL indexes, pooling backend or public defaults were introduced. Larger polls and
batches are opt-in existing controls. Saturation tests use trivial application work;
real processing, shared counter contention, network RTT, production storage, larger
keyspaces, sustained 30k/s compaction, long-run catalogue growth and multi-hour
vacuum/checkpoint behavior still need qualification. The maintenance observations do
not quantify an isolated percentage cost against a matched no-maintenance hot-key
case; comparing its paced rate with the unpaced foreground ceiling would be invalid.


## Validation and next work

`./gradlew clean build compileBenchmarkKotlin acceptanceExample --warning-mode fail`
passed on JDK 25 / durable PostgreSQL 18.6: **15 unit tests and 417 integration tests**,
zero failures/skips, including PostgreSQL 17 rejection and all pooled failure tests.
The executable lifecycle example passed. The packaged JAR contains only
`jpgmq/db/migration/V1__initial_schema.sql`; every packaged class has Java 25 major
version 69. No migration or dependency changed. Disposable fixture databases and roles were
verified absent before the task containers, network and volume were removed. Gradle
and Docker image caches were preserved. Durable container block writes were about
16.9 GB including setup and the full validation suite, not just measured-phase WAL. The real-agent sampled, unsampled
and disabled modes passed the existing coroutine/propagation checks (11 / 0 / 0
exported spans; 11 / 11 / 0 domain metrics). Whitespace checks passed.

Next, qualify longer saturation on a production-like host/storage/network and a
larger compacted keyspace. Profile the large-payload transfer/decoding and compaction
preparation/publication costs before another optimization. Safe pruning of reclaimed
window metadata remains separate work. No default or stronger capacity guarantee is
justified by this single-machine, single-trial evidence.
