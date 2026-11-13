# PostgreSQL scaling review

The read-path follow-up is implemented and measured in the [polling comparison](polling.md).
The observations below describe the reviewed reference implementation.

Review of `6c3699d` found no production correctness defect in publication, rotation
or compaction recovery. It demonstrated read fan-out with attached window count.
**Recommend focused read-path work before tagging the alpha**, while retaining
the current rotation locks and logged candidates. A new storage layout, advisory-lock
conversion or candidate optimization is not a prerequisite for alpha. High-rate,
long-retention workloads are not qualified by existing performance evidence.

## Method

[PostgresArchitectureProbe](../src/benchmark/kotlin/io/github/jocube/jpgmq/PostgresArchitectureProbe.kt)
creates/removes its own database and ordinary schema-owner role, using actual library
read SQL, provisioning and compaction with a 12-connection Hikari pool. Administration
is used only to create/drop fixtures. No extension, monitoring role or server tuning
is required.

```sh
# A separate disposable project; run profiles sequentially.
JPGMQ_TEST_PORT=55442 docker compose --project-name jpgmq-architecture up -d --wait postgres
JPGMQ_TEST_PORT=55442 ./gradlew benchmark --args=architecture --warning-mode=fail
# Focused alternatives, rather than repeating the entire probe:
JPGMQ_TEST_PORT=55442 ./gradlew benchmark --args='architecture locks' --warning-mode=fail
JPGMQ_TEST_PORT=55442 ./gradlew benchmark --args='architecture memory-candidates' --warning-mode=fail
JPGMQ_TEST_PORT=55442 ./gradlew benchmark --args='architecture pruning' --warning-mode=fail
docker compose --project-name jpgmq-architecture down --volumes
```

Observed 2026-11-13: PostgreSQL 18.6 Alpine, pgJDBC 42.7.14, JDK 25.0.4, Docker
Desktop ARM64 on Apple M4. The container used two CPUs, a 2-GiB limit, 128-MB shared
buffers and **tmpfs**, with fsync, synchronous commit and full-page writes enabled.
These are exploratory query/CPU/WAL measurements, not durable disk-latency or
Linux-server capacity results. JSON plans, timings, prepared-statement counters and
SLRU statistics are written to `build/benchmarks/architecture/`.

A full probe inserts 16 small records per window and seven 4,096-record candidate
waves. It generated about 63 MB WAL, including provisioning. The separate memory-candidate
trial generated 36.6 MB including append/recovery. Two full probes and focused profiles
answered different hypotheses; no capacity suite was repeated. Measurements below
are small individual trials, not confidence intervals.

## Window fan-out

[Storage creation](../src/main/resources/jpgmq/db/migration/V1__initial_schema.sql)
uses one parent per topic, `PARTITION BY RANGE(window_id)`, with child primary keys
`(partition_id, record_offset, window_id)`. Logical and physical partition counts are
independent. [Read SQL](../src/main/kotlin/io/github/jocube/jpgmq/PartitionReader.kt)
filters its candidate prefix on logical partition and offset, not window identity.
That prefix cannot prune old windows. Index probes can find no matching offsets
quickly but still have to visit each child.

| Children | Plain poll p50 ms | Compacted poll p50 ms | Plain EXPLAIN planning ms | Plain shared buffer hits |
| ---: | ---: | ---: | ---: | ---: |
| 1 | 0.306 | 0.288 | 0.144 | 2 |
| 16 | 0.418 | 0.435 | 0.660 | 32 |
| 64 | 0.898 | 0.938 | 2.340 | 129 |
| 256 | 3.005 | 3.125 | 9.949 | 513 |

Calls returned eight 256-byte values from the newest window; eight warmups preceded
24 timed calls. pgJDBC used its normal preparation threshold. Plain timings are from
the focused pruning trial; compacted timings are from the full confirmation. EXPLAIN
used `ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON`; its cost is not added to the separate
JDBC measurements. Tiny children understate data volume and affect scan choices.
Compacted plans used an empty base/frontier zero to isolate recent-log fan-out, not
measure large-base replay.

At 256 children, the plain plan executed 512 child scans. Its prefix Merge Append
probed every child; the payload LATERAL flattened into a hash join scanning the parent
again. Compacted payload lookup pruned at runtime: 257 child nodes executed versus
512 planned, with 269 buffer hits. Its prefix still visited every window. LATERAL
syntax alone does not guarantee a parameterized lookup.

The smallest promising correction retains this layout: derive conservative lower
window bounds from sealing ends/current active identity, make them prunable inputs,
and preserve parameterized payload lookups. Never substitute only the active window,
cache a compaction frontier, or exclude old keyed-base survivors. Floor locking,
sparse cursors, bootstrap and concurrent rotation/reclamation must be covered before
adoption. Batch bound lookup to avoid unnecessary per-partition round trips.

Query-only prototypes isolated the effects. A same-statement scalar bound plus
`OFFSET 0` in the payload lookup executed two child scans with 15 buffer hits, but
still planned 512 nodes; p50 was 1.976 ms. A known literal lower bound on the prefix
plus the protected payload lookup reduced p50 to 0.694 ms. Planning remained 4.343 ms
because the payload side still planned 256 children. That literal was valid only for
this fixture. A complete fix must address planning and execution on both parent
references and test generic/custom plans with actual bound parameters. None of these
prototypes changes production SQL.

## DDL and logical boundaries

[Provisioning](../src/main/kotlin/io/github/jocube/jpgmq/StorageWindows.kt) creates
a standalone table, matching range check and indexes, then attaches it. PostgreSQL
documents SHARE UPDATE EXCLUSIVE on the parent for ATTACH, versus ACCESS EXCLUSIVE
for CREATE TABLE PARTITION OF; the check avoids scanning the child. Provision plus
activation took about 4.7–5.1 ms median here. This does not qualify DDL queues under load.

The same pgJDBC named statement survived attach without errors or changed result
types. Its generic-plan count increased while custom count stayed at five. At 257
children the first read after attach took about 14 ms, versus about 3 ms warm.
PostgreSQL invalidates dependent plans after DDL; the driver cannot avoid it.
Per-connection replan fan-out and memory at thousands of children remain unmeasured.

[Rotation policy](../src/main/kotlin/io/github/jocube/jpgmq/MaintenancePlan.kt) is
64 MiB of total relation storage or one hour for nonempty windows. Size is a trigger,
not a hard cap: scheduling allows overshoot. Ignoring overhead, 40K × 256 B/s crosses
64 MiB in 6.6 seconds; 225K/s crosses it in 1.2 seconds. The existing durable 40K/s
trial reclaimed nineteen windows in ninety seconds with two-second retention.
Hours/days of retention, or unlimited retention, leave far more attached children
than that trial tested. Larger windows reduce DDL/catalog pressure but delay
whole-window eligibility and retain more source history. Measure that trade-off
rather than increasing the threshold arbitrarily.

Compaction fundamentally needs an immutable committed logical prefix, not a sealed
physical table. Transactional heads already distinguish committed history from pending
publishers. The current implementation additionally relies on sealed-window age and
lifetime. Decoupling logical fold boundaries must replace that eligibility/reclamation
authority and preserve bootstrap caps; it is a protocol change. Logical jobs already
cover bounded 10,000-record / 8-MiB chunks, independent of physical partition sizes.

## Row locks and MultiXacts

[Publisher.lockWindow](../src/main/kotlin/io/github/jocube/jpgmq/Publisher.kt) holds
`FOR SHARE` until records/counters commit. Activation takes conflicting `FOR NO KEY
UPDATE`, then samples committed heads in a fresh READ COMMITTED statement. It does
not separately lock every head. Counter locks retain same-partition commit ordering;
controller/window/frontier locks serve different maintenance roles. Removing the
shared topic gate allows a producer's old-window selection to race activation.

Barrier-controlled overlap demonstrated:

| Gate | Transactions | New MultiXacts | WAL bytes | Elapsed s |
| --- | ---: | ---: | ---: | ---: |
| FOR SHARE, one worker | 100 | 0 | 9,680 | 0.057 |
| FOR SHARE, eight workers | 800 | 702 | 133,440 | 0.116 |
| Shared transaction advisory, eight workers | 800 | 0 | 0 | 0.106 |

`pg_get_multixact_members(xmax)` showed eight `sh` lockers. Ordinary `pg_stat_slru`
showed member/offset hit increases of 1,330/1,327, two/one zeroed pages, and no added
reads/writes during the overlap trial. Backend counters were flushed before comparison.
Timings include client/barrier work, and the advisory query differs; this is not an
end-to-end publisher speedup.

Actual publishing with eight independent logical partitions, 512 batches of 32,
created 448 MultiXacts over 16,384 records. Window-lock execution averaged 0.703 ms
including waits/network. Topic MultiXact age reached 1,150. An ordinary owner-issued
diagnostic VACUUM advanced it to zero; one live row, no dead tuples. This proves a
cost and ordinary cleanup, not sustained SLRU saturation or wraparound danger. Larger
batches amortize the gate. Group/replay shared rows can create MultiXacts as well.

Retain the row gate for alpha. An advisory alternative needs a database/schema/type/topic
namespace without truncating bigint identities, identical shared/exclusive keys on
every participating path, and deterministic ordering before counter locks. Acquire
the gate **before a fresh statement reads the pointer**: a waited advisory call inside
an old statement snapshot can observe a stale window. Transaction advisory locks
release on commit, rollback and backend loss, but do not replace declarative constraints.
Hash collisions, other applications' namespaces and shared lock-table capacity need
consideration. The isolated trial does not prove an equivalent replacement protocol.

## Candidate persistence

[Compaction](../src/main/kotlin/io/github/jocube/jpgmq/Compaction.kt) commits a monotonic
`building` identity/range, prepares bounded source outside the controller, then
re-locks/revalidates and commits candidate references with `ready`. Publication locks
controller, source window and frontier; exact binary-key replacement, frontier and
`published` share one transaction. Older/published identities return before source
access. Reclamation rejects building/ready sources; pruning retains references.
Logged references, not payload copies, recover/replicate with the ready transition.

Candidates are mathematically derived, but **ready-state recovery assumes durability**.
Truncating fixture candidates after ready caused the publication count check to fail
and rollback all base/frontier changes. Preparation returned the same ready job without
rebuilding; source stayed protected. This is safe failure, but would permanently stall
maintenance after a casual unlogged conversion. PostgreSQL truncates unlogged tables
after unclean recovery and excludes their contents from standby replication. This
was a missing-content injection, not an actual crash or standby promotion.

Six alternating whole-job waves used 4,096 distinct keys and 256-byte values, retaining
all candidate constraints. The last two logged/unlogged jobs averaged 106.70/106.48 ms
prepare-plus-publication. Preparation WAL fell from 1.010 MB to 0.001 MB; total job WAL
from 3.586 to 2.555 MB. Candidate insertion still took roughly 64–68 ms. Reduced logging
does not remove its dominant work. A drop-in unlogged change or FK removal is unjustified.
These pairs shared the full probe's pool after its forced-generic-plan diagnostics;
the separate memory-candidate profile below used a fresh pool with default plan policy.

A separate **experimental SQL interceptor** omitted candidate-row writes and supplied
selected offsets directly to existing source joins. It retained header/source locks,
original payloads and the atomic base/frontier transaction, bypassing per-candidate
FK work without altering the real table's constraints. After two warmup waves, two
logged jobs averaged 100.32 ms / 3.346 MB WAL; two memory-candidate jobs 42.26 ms /
2.765 MB. This is a material whole-operation opportunity, not maintained capacity.

The prototype lost its local preparation, explicitly returned ready to building under
the controller, rederived identical bounds, verified rollback and retried published
identity as a no-op. Production needs a coherent resumable state contract plus concurrent
takeover, bootstrap, cancellation, missing-source and failover qualification. It must
retain durable job identity/bounds and source protection. Never treat missing candidates
as an empty successful publication. Revisit this optimization separately after alpha;
the interceptor is not production code.

## Other suggestions

| Suggestion | Assessment |
| --- | --- |
| Sticky null keys | Publisher round-robins null keys; explicit partition affinity exists. Async has one bounded worker but a batch can lock all heads. Sticky batches could reduce lock sets at the cost of skew/distribution changes. Measure before adopting; not a correctness fix. |
| Consumer prefetch | `Consumer.pollBatch` permits one outstanding batch; commit revalidates ownership. Prefetch needs revoked-buffer, bounded-memory, cursor and acknowledgement state. First use larger bounded polls/commits; add only with processing-overlap evidence. |
| Transaction timeouts | Group operations set a local lease timeout only when disabled, preserving an existing timer. Maintenance bounds its settings; reads use five-second query timeouts. Caller acquisition/network limits still matter. Sync publishing has no blanket timer. Do not reset caller timers or assume a lease kills already validated work. |
| Maintenance staleness | `isRunning/lastFailure`, durable failures/next-run/lease and frontier/window backlog already expose state. `completedTasks` does not prove progress. Oldest-eligible age/frontier-lag alerts are useful; another coordinator is not. |
| Randomized histories | A small seeded reference model could complement deterministic mixed/failure tests. Model allowed compaction elimination and ambiguous outcomes. Long random stress cannot replace controlled races. |
| Experimental alpha compaction | Appropriate operational qualification for unproven large-keyspace/long-run capacity. It must not weaken replay, bootstrap or tombstone correctness promises. |

Application-owned JDBC publication is a distinct post-alpha capability. Direct
participation would hold topic/head locks until caller commit and return provisional
results, not durable acknowledgement. Rollback undoes records and counters; jpgmq must
not commit/close/retry that transaction. Multi-topic work needs a global lock order
and may stall rotation/publishing during application work. Current Publisher deliberately
owns a short independent transaction.

A staged sequencer is an outbox alternative: application commit makes staging durable;
a later worker assigns consumer offsets and inserts records atomically with marking/
removing staging. Admission is not publication. Staging sequence order is not concurrent
application commit order; pending IDs cannot be treated as absent. Durable deduplication,
takeover, bounded staging/backpressure, per-key order and uncertain outcomes need explicit
contracts. This is a new delivery capability, not justification for raw offset reservation.

## Release decision and validation

No silent loss, broken fencing or atomic-publication defect was demonstrated.
Recommend **proceeding with focused read/window-count fixes before tagging**, retaining
physical windows, row locks, logged candidates and replay protocols. Parameterize safe
window bounds, protect bounded payload lookup, verify planning-time pruning and add
deterministic cursor/rotation/reclamation regressions before one full suite. Increasing
window size alone postpones unpruned reads. This investigation leaves production changes
for that focused review; it does not pronounce the current high-rate/long-retention path safe.

Docker Desktop results do not establish Linux, networked or managed-storage capacity.
One future Linux run should record durable storage/filesystem, RTT, hardware, WAL,
checkpoint/vacuum behavior and settings. With a bounded pool, compare one-partition
contention versus independent partitions and a small batch-size ladder. Measure commit
latency, complete durable acknowledgement, producer/read/decoding/fencing stages and
pool waits on common intervals, keeping warmup and drain separate. A maintained phase
must track eligible-frontier deficit, attached children, reclamation and storage/WAL
trends **while publishing continues**. Observe several maintenance/vacuum/checkpoint
cycles within a declared write budget. Even that cannot prove indefinite stability.
No cloud infrastructure or credentials were used here.

The probe compiled with warnings as errors. **85 existing PostgreSQL integration tests**
passed across reading, windows, compaction, reclamation and metadata pruning, with zero
failures/skips. No production Kotlin, migration or public API changed; no full suite or
historical capacity benchmark was rerun. The architecture-document correction removes
the inaccurate claim that activation separately locks every head. Disposable databases,
roles, container and network were removed.

Sources: PostgreSQL [partition pruning/DDL](https://www.postgresql.org/docs/18/ddl-partitioning.html),
[prepared-plan invalidation](https://www.postgresql.org/docs/18/sql-prepare.html),
[MultiXacts/vacuum](https://www.postgresql.org/docs/18/routine-vacuuming.html),
[row/advisory locks](https://www.postgresql.org/docs/18/explicit-locking.html),
[unlogged durability](https://www.postgresql.org/docs/18/sql-createtable.html),
and [pgJDBC preparation](https://jdbc.postgresql.org/documentation/server-prepare/).
