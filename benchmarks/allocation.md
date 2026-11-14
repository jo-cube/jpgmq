# Bulk offset allocation

Publishing previously locked/validated the affected counters in one ordered query,
then used JDBC batching to execute one UPDATE for each logical partition. Batching
amortized the network exchange, but PostgreSQL still executed each UPDATE separately.
A 256-record batch spread over 256 partitions executed 256 counter updates.

Allocation now advances up to 1,024 counters in one UPDATE FROM VALUES statement.
The original ordered locking query and whole-request validation remain separate:
unknown partitions and arithmetic overflow fail before any counter is changed.
Every counter lock remains held through record insertion and commit. Splitting a
large request into update chunks does not split its transaction. The implementation
adds no cache, concurrency, dependency, storage object or public configuration.

## Measurement

Observed 2026-11-14 on the local macOS ARM64 development machine, PostgreSQL 18.6
in the disk-backed Compose fixture (two configured CPUs / 2 GiB), JDK 25.0.4,
pgJDBC 42.7.14 and a pre-initialized two-connection Hikari pool. `fsync`,
`synchronous_commit` and `full_page_writes` remained on. Before uses `4fcf10b` with
the new benchmark only; after uses the bulk-update implementation.

```sh
just postgres-up
./gradlew benchmark --args='allocation before' --warning-mode=fail
# Apply the production change, retaining the same benchmark and database configuration.
./gradlew benchmark --args='allocation after' --warning-mode=fail
just postgres-down
```

The fixed profile creates isolated ordinary-owner fixtures. Each case warms up
32 calls, then records three trials of 128 calls. The table reports the median
of the three mean call durations. Each version runs in a separate JVM, without
concurrent tests/benchmarks. No cache flushing or PostgreSQL tuning is performed.
Generated raw trials are `build/benchmarks/allocation/{before,after}.json`.

| Touched partitions | Reserve + rollback ms before → after | Complete publish ms before → after | Publish time reduction |
| ---: | ---: | ---: | ---: |
| 1 | 0.617 → 0.621 | 1.824 → 1.671 | Small-case timings are inconclusive |
| 8 | 0.777 → 0.636 | 1.943 → 1.758 | 9.5% |
| 64 | 1.974 → 1.444 | 3.603 → 2.950 | 18.1% |
| 256 | 4.739 → 2.378 | 6.484 → 4.059 | 37.4% |

Reservation always allocates 256 offsets, distributed uniformly over the requested
partitions, and rolls back so it never commits offsets without records. Complete
publication uses the actual Publisher with 256 records of 256-byte values, default
headers, explicit partition routing and a durable commit. It includes connection
borrowing, routing/encoding, topic locking, allocation, insertion and commit; it
excludes consumption/application processing. Counts and final counters are checked.
Each version publishes 425,984 records including warmup, and checks a 512-MiB WAL
guard at case boundaries. Observed whole-profile WAL was 248,989,392 bytes before
and 248,166,416 after; this does not establish a meaningful WAL reduction.

The strongest result is removing repeated database execution in wide fan-out
batches, a normal possibility with keyed/round-robin routing on a many-partition
topic. Single-partition allocation was effectively unchanged; small timing shifts
should not be treated as an optimization claim. These short local trials do not
establish saturated delivery capacity, contention behavior, networked PostgreSQL
latency, or a bound on long-term storage. Larger payloads can make allocation a
smaller share of publication time.

## Correctness and scope

Regression tests cover more than 1,024 counters, reversed request order, differing
counts/nonzero starting offsets, overflow in a later chunk before any writes, and
SQL rejection after an earlier chunk with full rollback. Existing tests protect
ordered locking across topics, concurrent publishers, independent partitions,
savepoints, window rotation, cancellation and ambiguous commit outcomes.

Existing bounded read/pruning, verified-empty polling, borrowed payloads and async
backpressure are retained. No speculative pooling, header fast path or prefetch was
added. Combining maintenance timeout setup queries was rejected: a lost setup reply
would hide the prior session setting and force discarding an otherwise recoverable
connection. Existing compaction candidate-persistence cost deserves a separate
recovery-protocol investigation; removing logged staging or its constraints is not
part of this change. Large retained-window counts and maintained compaction/vacuum
capacity remain the qualifications described in the other benchmark reports.

Validation passed: the full Gradle build (18 unit and 462 PostgreSQL integration
tests, zero failures/skips), benchmark compilation, six release-script tests,
local artifact/reproducible-build validation, the independent example in separate
seed/resume processes, and the sync/async quick delivery smoke profile.

