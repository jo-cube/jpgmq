# Focused telemetry overhead

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew telemetryBenchmark --warning-mode fail
docker compose -f compose.yaml -f compose.benchmark.yaml down --volumes
```

The task creates/drops one isolated database and ordinary application role. It uses
the existing disk-backed Compose override: PostgreSQL 18.6 Alpine 3.24, ordinary
durability (`fsync`, `synchronous_commit`, `full_page_writes` on), JDK 25.0.4,
Kotlin 2.4.21, Gradle 9.7.1, pgJDBC 42.7.14, OpenTelemetry 1.68.0. No external
observability server, extensions, tuning, or privileged monitoring is used.

The fixed fixture has 256-byte values, binary keys, four logical partitions, one
producer, 32-record batches, and 10-ms async linger. Two pre-opened connections
bound capacity and avoid connection-setup noise. Actual peak usage was **one**;
all were returned. Two small trials reverse mode order to expose warmup bias:
absent global telemetry, registered no-op API, always-off tracing with SDK metrics,
and recording tracing/metrics with in-memory collection. SDKs/exporters are test
fixtures only. There are no exporter threads in this experiment.

Each mode/trial appends 512 synchronous and 512 async records, then consumes and
commits all 1,024 records in bounded polls. Idle planning runs 32 one-topic probes;
this isolates planning overhead rather than measuring the complete scheduler,
catalog pagination, claim handling, or timer waits. A common synchronous warmup
precedes measurements. Total measured appends: **8,192**, approximately 2 MiB of
payload. Measured WAL: **4,525,368 bytes**, including progress commits. Raw output
is preserved in [telemetry.csv](telemetry.csv); reruns write
`build/benchmarks/telemetry.csv`. Historical baselines are unchanged.

| Mode | Sync ms / 32-record batch | Async average ms / batch | Poll+commit ms / 32 records | Idle planning ms / probe |
| --- | ---: | ---: | ---: | ---: |
| Absent | 1.63–1.71 | 1.40–2.65 | 3.09–3.85 | 0.25–0.50 |
| No-op | 1.29–1.67 | 1.41–1.88 | 3.17–3.36 | 0.26–0.28 |
| Unsampled + metrics | 1.67–2.39 | 1.46–1.58 | 3.08–3.68 | 0.26–0.45 |
| Recording + metrics | 1.44–2.02 | 1.47–1.55 | 3.05–3.31 | 0.29–0.30 |

Async values divide total drain time by transaction count, not individual receipt
latency. Polling includes fenced commit and one final empty read. Every async
transaction contained exactly **32 records**: small time-triggered batches do not
explain the variation. These short timings show substantial JIT/scheduling noise;
they do not establish a statistically useful percentage overhead or a speedup.
Minor accessor/self-link bookkeeping corrections after the run did not change SQL,
metadata size, or batching and were not another reason to rewrite the fixture.

Prepared-statement counts were identical in every mode: **64 per 512 published
records**, **332 per 1,024 consumed/committed records**, and **32 per 32 idle probes**.
Counts exclude raw statements/transaction commands and therefore are not network
round-trip counts. Publishing used 16 transactions per mode; polling/committing
used 65. Instrumentation added no SQL. The benchmark collects counters around the
existing operations rather than issuing a monitoring query per record.

W3C traceparent adds 84 encoded bytes per record when a trace context exists.
Measured publishing WAL rose by roughly **88–89 bytes/record** with unsampled or
recording SDK tracing. Metrics alone write no database data. Using existing encoded
sizes avoids additional payload copies or SQL. Heap/index growth is limited to the
ordinary extra header bytes; no storage schema/index was added.

Approximate second-trial allocations (all live JVM threads, including benchmark
bookkeeping) were 1.22/1.36 KiB per published record for absent sync/async telemetry,
2.33/2.27 KiB with unsampled SDK tracing/metrics, and 2.90/2.94 KiB when recording.
Poll+commit allocations were about 1.90, 2.58, and 3.16 KiB per record respectively.
These are allocation-counter differences, not retained heap or a per-record span
count. First-trial initialization is visibly more expensive. No per-record spans,
SDK initialization, exporter configuration, or background telemetry tasks exist in
production jpgmq.

The run uses small compressible values and one writer; it is an overhead check,
not another publishing capacity benchmark. It does not measure real exporter costs,
agent/JDBC instrumentation, large trace state, or a long-lived workload. Disposable
databases/roles, containers, and the test volume are cleaned up after validation;
Gradle and Docker image caches are preserved.
