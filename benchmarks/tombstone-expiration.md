# Tombstone-expiration diagnostic

PostgreSQL 18.6 Alpine 3.24 on Docker Compose's disk-backed `benchmark-data` volume,
JDK 25.0.4, Kotlin 2.4.21, Gradle 9.7.1, macOS ARM64. PostgreSQL defaults remained
enabled: fsync, synchronous_commit, full_page_writes. No checkpoint/autovacuum tuning,
extensions, monitoring privileges, or superuser application connections.

Reproduce with the existing Compose override and focused integration case:

```sh
docker compose -f compose.yaml -f compose.benchmark.yaml up -d --wait
./gradlew integrationTest --tests '*TombstoneExpirationIntegrationTest.bounded indexed expiration*'
```

The test writes `build/tombstone-expiration/diagnostic.txt`. Its isolated ordinary-role
database contains 128 live keys with deterministic incompressible 4 KiB values and
32 latest tombstones with 4 KiB binary headers, in one logical partition. The fixture
ages base tombstone timestamps instead of waiting an hour. Four synchronous operations,
each borrowing one connection, expire eight tombstones apiece. Measurements cover
connection/transaction setup, controller acquisition, expired-bootstrap cleanup,
protection check, validity locking, deletion, H publication, commit and close.

One clean full-suite run measured:

| Observation | Result |
| --- | --- |
| Complete operation latencies | 8.38, 7.98, 7.53, 7.56 ms |
| Explicit statements | 6 per operation; 24 total (driver transaction messages additional) |
| Approximate total WAL | 8,088 bytes for all four operations |
| Base heap / indexes before | 24,576 / 65,536 bytes |
| Base heap / indexes after expiration | 24,576 / 65,536 bytes |
| Base total including TOAST before / immediately after | 1,048,576 / 1,048,576 bytes |
| Total after ordinary owner VACUUM ANALYZE | 884,736 bytes |
| Surviving live rows | All 128 retain the same ctid, xmin and value hash |
| Explicit empty-state bootstrap afterward | All 128 live records reconstructed |

The oldest-prefix query naturally used `compacted_1_tombstones` with an index-only
scan, two buffer hits, eight heap fetches, and about 0.02 ms execution time. The
existing base primary key supplies exact partition/offset deletion lookups. Only
tombstones have entries in the new age index; live payloads are not indexed or rewritten.

WAL is a cluster-wide LSN difference around the complete operations, not an isolated
per-statement counter; unrelated/background activity can add noise. This was a small
warm diagnostic, not a sustained-throughput or checkpoint-heavy benchmark. Full-page
images can increase costs after checkpoints. Fixture aging itself produced 32 base
updates before measurement; statistics afterward reported 32 updates, 32 deletes and
64 estimated dead tuples. Those aging updates are not expiration work. Normal vacuum
cleaned fixture/expiration versions and TOAST storage; it did not shrink indexes here.
Do not infer immediate file reclamation from a DELETE or extrapolate capacity from
four small operations.

Normal continuation gains no SQL round trips. Validation reads one extra boundary
column under its existing replay-row lock; grouped validation also checks the durable
bootstrap qualification by assignment primary key. Pending bootstrap commits add one
validity SELECT before deletion-history validation (the earlier bootstrap diagnostic's
seven statements become eight). No producer SQL or compaction input batching changed.
Existing publishing/read/compaction baselines were preserved and not rerun.
