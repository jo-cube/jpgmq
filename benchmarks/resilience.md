# Bounded mixed-workload and agent validation

## Reproduce

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew clean build compileBenchmarkKotlin --warning-mode fail
python3 scripts/validate-agent.py
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

For just the interaction fixtures, run `./gradlew integrationTest --tests
jpgmq.MixedWorkloadIntegrationTest`. Reports go to `build/resilience/mixed.txt`
and `build/agent/`. The agent launcher normally runs fresh JVMs; `--existing`
explicitly verifies already generated logs. The reviewed compact summaries are
[mixed-workload.txt](mixed-workload.txt) and [agent-validation.json](agent-validation.json).
Historical benchmark tasks were not rerun.

## Workload and correctness

JDK 25.0.4, Kotlin 2.4.21, Gradle 9.7.1, pgJDBC 42.7.14, durable disk-backed
PostgreSQL 18.6 Alpine 3.24. `fsync`, `synchronous_commit`, and `full_page_writes`
were on. Application operations use ordinary isolated database owners. Fixture
creation and the role connection-limit fault use the existing test administrator;
the library needs no privileged monitoring, extension, or server tuning.

Two topics each have four logical partitions. The fixture seeds 64 compacted base
records, then publishes 512 events and 512 keyed updates/deletions/resurrection in
eight bounded phases. Each phase submits async records before a synchronous batch,
allowing their transactions to overlap. Values are 260 bytes, with one eighth of
state values enlarged to 4,100 incompressible bytes to exercise TOAST. Async batches
are limited to 16 records and 64 buffered records. Two live group members share the
event topic while two embedded maintenance handles compete for work.

The fixture controls interleavings with channels, transactions, observed lock waits,
and latches. Lifecycle timestamps are aged **only in the disposable fixture** to
exercise hourly rotation/daily retention without waiting hours or writing 64 MiB
per window. Maintenance's existing internal test cadence is 50 ms. Production
rotation, retention, bootstrap validity, and scheduling defaults are unchanged.

Assertions cover every acknowledged event's exact partition/offset/payload, unique
offset identities, rebalance rejection and replay of a stale batch, an abandoned
bootstrap's cap and explicit expiration failure, release of compaction restrictions,
lagging-consumer retention failure, physical reclamation, tombstone expiration,
later key resurrection, and a fresh empty-state bootstrap matching the final live
keyspace byte for byte. Uncommitted replay is expected, not duplicate suppression.
All compaction frontiers catch up, no eligible maintenance remains, and claims and
borrowed connections are released on close.

Separate deterministic fixtures exhaust an ordinary role's four connection slots:
accepted async work fails `NOT_COMMITTED`/`53300`, consumer construction fails
explicitly, and maintenance resumes after slots are released. A new producer and
consumer recover normally. Another fixture holds a multi-partition producer before
commit, observes rotation blocked in PostgreSQL, cancels that maintenance instance,
verifies the reader sees no pending records, then commits and lets a replacement
instance activate the reusable prepared window. All 48 records/progress survive.
Existing lease/fencing, backend-loss, and interrupted detach/`FINALIZE` tests also
remain in the full suite.

## Observations

The final capped observation ran for 5.06 seconds. This is a deliberately paced,
unpooled interaction experiment, **not sustained capacity** or a pooling benchmark.

| Measurement | Observation |
| --- | ---: |
| Event publication during measured publish calls | 3,073 records/s |
| Foreground polling/processing/fenced commits | 1,993 records/s |
| Whole-scenario acknowledged event rate | 101 records/s |
| First-delivery p50 / p95 | 35.5 / 291.2 ms |
| Async transactions / mean occupancy | 16 / 16 records |
| Maintenance completed passes | 47 |
| Maximum sampled per-partition frontier lag / final lag | 80 / 0 offsets |
| Maximum sealed windows / final pending topics | 13 / 0 |
| Peak borrowed connections / mean acquisition including connect | 4 / 3.29 ms |
| Sampled heap peak / total JVM allocation / GC | 39.7 MiB / 246.7 MiB / 20 ms |
| Measured WAL | 2,501,096 bytes |
| Physically dropped relation storage | 1,843,200 bytes |

The first-delivery distribution includes controlled rebalance and maintenance pacing.
There were 124 replayed deliveries from revoked uncommitted work; all identities and
bytes matched. Fully occupied batches provide no evidence for a batching change.
Unpooled connection setup (604 borrows) and fixture/driver/SDK allocations materially
affect these results; they are not allocation measurements of the publisher alone.
No connection pool was added. Applications must budget bounded pool acquisition and
capacity for foreground operations plus up to two connections per active maintenance
handle and consumer.

Heap/index/TOAST+auxiliary bytes changed from `65536:335872:73728` before base seeding
to `286720:499712:507904` after reclamation. Reclaimed source partitions disappear;
two active windows remain. Fifteen reclaimed metadata rows and 60 sealing-boundary
rows remain, demonstrating linear metadata accumulation rather than a claimed
metadata-pruning guarantee. Final table statistics reported 205 live / 1,401 dead
tuples and zero manual/autovacuum runs. This short run does not exercise ordinary
long-term autovacuum or establish a retained-heap bound. No forced vacuum was used.

Phase snapshots observed no lock waiters and a maximum transaction age of 2.34 ms;
they can miss short waits. The separate blocked-rotation fixture proves the intended
lock wait and cancellation/recovery behavior directly. WAL includes coordination,
progress, DDL, compaction and diagnostic timestamp changes; it is not pure WAL/message.

## Real Java agent

The isolated application uses [Java agent 2.33.1](https://github.com/open-telemetry/opentelemetry-java-instrumentation/releases/tag/v2.33.1)
(SDK 1.67.0) with the library's API 1.68.0 and coroutine 1.11.0 dependencies. Its
classpath deliberately excludes SDK/testing/exporter dependencies: the agent owns
them. Ordinary configuration selects `logging-otlp` traces, `console` metrics, no log
exporter, and `kotlinx-coroutines` instrumentation enabled. JDBC instrumentation is
disabled to isolate domain telemetry. No external collector or observability service
is started. Each application JVM has a 256-MiB heap cap and cleans its database/role.

Sampled mode exported 11 spans and 11 domain metric instruments. The receive span's
three links exactly matched stored creation contexts and exported origin spans;
its parent was the application processing span. Distinct async contexts survived
`async`, `yield`, and an IO dispatcher transition. Repeated binary headers survived.
Unsampled mode exported zero spans and 11 domain metrics with valid unsampled
propagation. SDK-disabled mode exported neither domain spans nor metrics and added
no propagation headers. Domain point attributes contained only fixed operations,
system, and error categories, with at most three series per instrument.

Agent exports exposed one defect: default unit-independent histogram buckets grouped
normal second-valued operation durations below five seconds. A failing regression
test reproduced it. Duration/queue instruments now supply the messaging convention's
5-ms-to-10-s bucket advice, verified through both the SDK and actual agent export.
No delivery, storage, scheduling, public API, or per-record work was changed by this
fix. Console parser checks cover both SDK histogram and counter attribute formats.

The clean full build passed **15 unit and 436 integration tests**. A subsequent
single-case rerun added before/after storage observations and passed. The agent's
sampled/unsampled/disabled checks passed separately. These checks do not quantify
real collector/exporter costs, exhaustively validate other agent versions, or replace
a longer, application-pool-backed soak with normal vacuum/checkpoint behavior.

Longer operational validation is still needed for sustained vacuum behavior,
connection-pool sizing, and safe maintenance-metadata pruning.
