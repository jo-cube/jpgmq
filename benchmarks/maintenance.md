# Embedded-maintenance diagnostics

PostgreSQL 18.6 Alpine 3.24, JDK 25.0.4, Kotlin 2.4.21, Gradle 9.7.1, macOS ARM64.
Validation used the existing disk-backed Compose override, with fsync,
synchronous_commit and full_page_writes enabled. No server tuning/extensions or
privileged application connections. Small fixtures reuse correctness tests; unchanged
producer/read/compaction benchmark suites were not executed.

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew integrationTest --tests jpgmq.MaintenanceIntegrationTest
```

Reports appear under `build/maintenance/`. Focused tests shorten the internal idle
cadence to 50 ms to avoid wall-clock waiting; public defaults remain 5 seconds idle
and 100 ms while progressing. This is a diagnostic, not a sustained-capacity benchmark.

| Workload | Observation from a clean-suite run |
| --- | --- |
| Three idle probes, one empty compacted topic | 18 explicit statements including setup/shutdown; task xmin/generation unchanged |
| Idle connections | Peak 1; retained 0 |
| Idle approximate cluster WAL delta | 72 bytes including cleanup/background noise; no task-row writes |
| Two-record compacted lifecycle | About 278 ms, 3 completed passes/claim generations |
| Lifecycle WAL | About 71,880 bytes, including window DDL, compaction, reclamation, expiration and claim metadata |
| Concurrent detach while an old raw reader pins history | 2 maintenance sessions; publication into the active window still succeeded |
| Shutdown/restart in pending detach | Explicit cancellation left recoverable pending detach; replacement finalized/dropped it |

SQL counts exclude driver-generated transaction/isolation messages. WAL uses ordinary
read-only cluster LSN functions and can contain unrelated/background traffic. The
small warm run does not represent full-page-image/checkpoint costs or large-key churn.
Idle discovery reads bounded topic pages and index prefixes, without claiming work
or writing a check timestamp. Each active task adds claim/renew/finish writes and
claim-row fencing per transaction, rather than any per-record protocol.

Rotation limits catalog growth from idle topics; window identities/ends and one
maintenance row per topic remain durable. Existing record batching and consumer
fencing tests ran unchanged. There is no new producer-path maintenance query. The
fixed per-cycle budget can fall behind sustained publishing; these numbers do not
establish sufficient compaction capacity for every workload.

The Milestone 15 migration review used two populated V10 bases with 80 rows each
(64 live values, 16 tombstones, 256-byte values). V11 preserved ctid/xmin/content,
waited for the expected base SHARE lock, and left valid partial indexes. A forced
failure on the second base rolled back the first index, shared columns, function
replacement and history; retry succeeded without repair. One warm retry took about
25 ms. This small-fixture time cannot predict a large-base upgrade: each base must
be scanned and V11's shared metadata locks remain held through all index builds.
