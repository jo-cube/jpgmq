# Polling efficiency and window sizing

## Empty polls on PostgreSQL 18

The bounded `idle LABEL` profile uses PostgreSQL 18.6 Alpine, a durable Docker volume,
JDK 25, a six-connection Hikari pool, eight logical partitions and an ordinary schema
owner. `fsync`, `synchronous_commit` and `full_page_writes` are on. Each case warms up
ten sweeps, then measures 128 polls per member, excluding registration and cleanup.
The one-day membership lease excludes heartbeat/rebalance writes from this isolated
comparison. Normal idle groups still heartbeat at their configured cadence.

Before measurements used the locking path at commit `2445ba6`. After measurements
use the read-only verified-empty path on identical fixtures. Members poll sequentially
within a sweep; this is not a concurrency or saturation benchmark.

| Members | Polls | XIDs before → after | WAL bytes before → after | Prepared statements/poll before → after | Mean poll ms before → after |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 128 | 128 → 0 | 69,824 → 0 | 11 → 1 | 2.464 → 0.655 |
| 4 | 512 | 512 → 0 | 106,808 → 0 | 5 → 1 | 1.251 → 0.512 |

Statement counts exclude the locked path's separate timeout statement and JDBC
BEGIN/COMMIT. WAL is the cluster-wide insertion-LSN difference, not a permanent
zero-WAL guarantee for a running application. Small loopback timings do not establish
networked PostgreSQL capacity or end-to-end messaging throughput.

Only a prior empty result enables the precheck. One statement verifies live membership,
the complete assignment/generation set, initialized durable cursors, finished bootstrap,
replay/deletion boundaries and equality with committed producer ends. It never advances
a cursor or certifies bootstrap completion. New data, changed metadata, sparse tail
uncertainty and errors use the existing fenced transaction. Continuous record delivery
adds no precheck. The first data-bearing poll after an idle interval pays one extra
statement; avoiding all idle row-lock writes justifies that transition cost.

A concurrent commit after the precheck snapshot may wait until the next poll. No
records or authority are returned by this snapshot. Deterministic latch tests publish,
expire membership, reclaim history and expire deletion history after that snapshot;
the next poll delivers the records or reports the appropriate failure.

```sh
just postgres-up
./gradlew benchmark --args='idle current' --warning-mode=fail
just postgres-down
```

Generated results live in `build/benchmarks/idle/`. The profile also inserts 4,096
records per payload size, with a 16 MiB WAL guard per fixture. Measured raw child
storage was 1,712,128 bytes for 256-byte values and 5,111,808 bytes for 1-KiB values:
1.633× / 1.219× value bytes, including heap, indexes and auxiliary storage. Corresponding
publication WAL was 1,927,376 / 5,082,640 bytes. These small append-only fixtures do
not characterize long-term vacuum, base churn, TOAST or larger payload amplification.

## Capacity implications

Plain windows use `min(time target, size target)`: the time target is retention/64,
clamped between one hour and one day; unlimited history uses one day. The size target
is 256 GiB of total relation storage. Compacted windows use fifteen minutes or 1 GiB.
Checks happen during maintenance, so a target is not a strict maximum. Larger windows
do not increase the per-job compaction bounds.

The following are **arithmetic projections**, not large-fixture performance results.
They use the observed 418 / 1,248 physical bytes per 256-B / 1-KiB record, uniform
ingestion and seven-day plain retention, excluding maintenance backlog:

| Records/s | Value bytes | Former 64-MiB children retained | Current children retained | Current interval | Current child GiB |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 20,000 | 256 | 75,344 | 65 | 2.625 h | 73.6 |
| 40,000 | 256 | 150,686 | 65 | 2.625 h | 147.2 |
| 225,000 | 256 | 847,601 | 208 | 48.7 min | 256 |
| 40,000 | 1,024 | 449,892 | 111 | 91.8 min | 256 |
| 225,000 | 1,024 | 2,530,634 | 619 | 16.3 min | 256 |

Byte limits and a fixed child-count target cannot both hold at arbitrary ingestion
rates. Retention also requires storing the data itself: 40K/s of 256-B values implies
about 9.2 TiB of seven-day physical history at this small-fixture amplification, before
overshoot. Unlimited plain history and large compaction lags still grow catalogs.
Do not interpret the 225K/s foreground measurement as maintained multi-day capacity.
[PostgreSQL's partitioning guidance](https://www.postgresql.org/docs/18/ddl-partitioning.html)
also makes planning and memory costs dependent on retained/pruned child counts.

At 40K/s, the compacted 1-GiB threshold projects rotations about every 64 seconds
for 256-B values and 22 seconds for 1-KiB values: sixteen times fewer byte-triggered
rotations than before. Immediate folding/reclamation no longer waits for a multi-day
tombstone lifetime. These projections do not prove that compaction keeps pace.

## Further work requiring a separate protocol review

For substantially larger compacted workloads, logical sealing independent of physical
rotation is preferable to repeatedly shrinking physical windows. A bounded design
could capture a committed exclusive end and database timestamp for immutable offset
ranges inside an active child, then use the existing durable job identity and atomic
base/frontier publication. Future publishers only append at or above that end. Jobs
must pin source identities through preparation/publication; reclamation must still
prove complete per-partition coverage and absence of unfinished source references.
Age eligibility, rotation during capture, worker replacement and ambiguous commits
need explicit recovery tests before adopting this extension. No such protocol is
implemented here.

Single-transaction compaction remains a hypothesis for reducing candidate persistence.
Keep separate DELETE and INSERT statements until uniqueness and statement semantics
are proved: sibling data-modifying CTEs have no guaranteed execution order, and
RETURNING is their communication mechanism. See the [PostgreSQL WITH contract](https://www.postgresql.org/docs/18/queries-with.html).
Topic-gate replacement, per-partition workers, retries, prefetch and outbox publishing
remain separate investigations. Existing `lastFailure`, `completedTasks` and durable
maintenance claims support inspection; they do not certify that maintenance is keeping
pace. Frontier/backlog trends are still required.
