# Public consumer costs

Measured 2026-11-11 by `ConsumerIntegrationTest` during a clean build on
PostgreSQL 18.6 Alpine 3.24, using the repository's tmpfs Docker Compose environment.
JDK 25.0.4, Gradle 9.7.1, Kotlin 2.4.21, pgJDBC 42.7.14, coroutines 1.11.0;
Apple M4/macOS ARM64, 24 GiB host RAM, Docker Desktop 4.86.0/engine 29.7.2/Compose 5.3.1.

Reproduce with `docker compose up -d --wait --wait-timeout 90` followed by
`./gradlew integrationTest --tests jpgmq.ConsumerIntegrationTest`.
Clean up with `docker compose down --volumes`. Tests create/drop isolated databases;
the diagnostic writes `build/consumer/costs.txt`.

One consumer, three logical partitions, a 30-second lease, and 1,024 records seeded
in partition zero through `Publisher`. Each record has a one-byte value, a null key,
and empty headers. Calls use the public API with a 256-record limit and zero idle
wait. Times include unpooled connection establishment, transaction completion, and
connection cleanup. Statement counts exclude implicit BEGIN/COMMIT. These are
single-call diagnostics, not throughput measurements or latency percentiles.

| Operation | SQL statements | Elapsed ms |
| --- | ---: | ---: |
| first poll, 256 records | 8 | 10.09 |
| commit first batch | 6 | 6.92 |
| steady poll, 256 records | 6 | 8.99 |
| commit next batch | 6 | 6.75 |
| repeat older committed batch | 3 | 5.37 |
| empty poll, three partitions | 6 | 7.37 |

A stable read sweep uses one transaction-local timeout statement, two statements
to lock the group and discover live assignments, and one bounded read per visited
partition. Fairness rotates the starting partition, so the measured steady poll
visits both empty partitions before reaching partition zero. The first poll also
initializes durable positions through the existing fenced progress protocol.
An advancing commit uses the existing five-statement progress operation plus the
timeout statement. Repeating an acknowledged batch validates ownership without
rewriting progress. No additional statement is issued per delivered record.

The foreground diagnostic observed a peak of one connection and zero retained
connections after calls or close. Maintenance can overlap foreground work, so a
pool must allow up to two concurrent connections per consumer. There is no
connection or thread per logical partition and no connection held during processing
or idle waits. A maintenance cycle uses two statements for heartbeat and five for a
no-change reconciliation, in separate short transactions, every lease/3. Membership
changes may require the existing bulk assignment writes.

No producer benchmark was rerun: publishing, storage layout, and reader SQL are
unchanged. Existing publishing, reading, coordination, and progress baseline files
are preserved. This diagnostic measures the added lifecycle and fencing costs;
it does not establish sustained consumer throughput or quantify WAL/lock-wait costs.
