# Running in production

## Startup

Use JDK 25 and a durable PostgreSQL 18+ primary at READ COMMITTED.
Run `Jpgmq.initialize` through a direct owner pool with session affinity.
Allow Flyway several connections. Concurrent starts wait in turn without
a retry limit, roughly one per second. Two Flyway starts at the same
moment in one JVM share the lock retry setting. Run application migrations
separately. See [Spring Boot](spring.md).

Check the schema owner for `42501` and blocking locks before increasing
`requestTimeout`. PostgreSQL’s `statement_timeout` applies separately.
`createTopic` requires a matching definition on repeat.

## Size the pool

Allow for concurrent work including other applications. Return clean
writable connections. Either pool auto-commit default works. Never wait
for another loan while holding the last one.

| User | Simultaneous connections |
|---|---|
| Consumer | One foreground and one heartbeat. One slot works for short transactions. Allow three with concurrent cleanup. |
| Publisher | One per running `publish` statement including interrupted waits, plus up to `maxInFlightRequests` sends. Caller transactions supply their own. |
| [Cleanup](cleanup.md) | One shared per DataSource object, returned between steps. |

Set `maxInFlightPerPartition` below pool size for long lock waits.
Use 1 for two slots. Allow separately for the lock holder, other
publishers and sends. Multi-partition lists and calls over 4,096 records
or 8 MiB bypass sharing and can each take another loan. Queued calls awaiting a
partition use none. Higher limits overlap round trips. Lower limits gather larger batches.

Separate publishers by database and role. Workers do not inherit thread
locals. For request-specific state supply your own connection.
Keep transactions shorter than the lease even with delayed renewal.
Slow SQL logs and errors can expose keys, values and headers.
Set PostgreSQL [`log_parameter_max_length`](https://www.postgresql.org/docs/18/runtime-config-logging.html#GUC-LOG-PARAMETER-MAX-LENGTH)
to zero to omit bind parameters and pgJDBC [`logServerErrorDetail=false`](https://jdbc.postgresql.org/documentation/use/)
to suppress rejected row details.

## Long transactions

Sort `pg_stat_activity` by oldest `xact_start`. Check `backend_xmin`
and `idle in transaction`. Consult owners before interrupting work.
Finish transactions promptly. Old snapshots prevent vacuum from removing
old versions. Tables and indexes grow, slowing updates and rebuilds.

Vacuum allows reuse but may leave files large. `REINDEX TABLE CONCURRENTLY
jpgmq.latest_<id>` shrinks bloated indexes online. Returning heap space
can require a table rewrite. Even `pg_repack` takes brief ACCESS EXCLUSIVE
locks at both ends. It is untested here.

## Timeouts and shutdown

Set finite checkout, connection, socket, callback and server statement
limits. `requestTimeout` requests cancellation per borrowed statement.
It cannot bound a call with multiple statements, loans, recovery or queued
reads. Caller connections and effects retain their own limits.

| Allow for | Budget |
|---|---|
| Shared publish | Up to one request timeout before checkout, then checkout and another request timeout. Late joiners inherit remaining wait. Expiry before checkout gives `NOT_COMMITTED`. Independent lists skip this wait. |
| Heartbeat | Shorter of request timeout and half the heartbeat interval, rounded down to at least 1 ms (default 7.5 s). Keep checkout well below the interval or even retry can miss renewal. |
| Socket read including commit and rollback | Request timeout plus 3 s, capped by any shorter pool limit. Cancellation starts by the earlier of request timeout and socket limit less 25% (at most 3 s earlier). Driver query limits still apply. |

Allow simultaneous cancel connections and check proxy forwarding.
jpgmq waits for started cancels. pgJDBC’s default `cancelSignalTimeout`
allows 10 s each to connect and read, overlapping socket waits.
With 30 s requests allow about 40–50 s on a silent link (11–21 s
with 1 s requests), excluding checkout, scheduling, DNS, blocked writes
and repeated reads. Configure TCP keepalives. PostgreSQL
[disconnect checks](https://www.postgresql.org/docs/18/runtime-config-connection.html#GUC-CLIENT-CONNECTION-CHECK-INTERVAL)
require a kernel-visible disconnect. Silence or a proxy can hide it.
Confirmed cancellation (`57014`) rejects a statement. A write can finish
first. No timeout undoes a commit.

Close handles before the pool. `close()` and publisher `flush()` default
to 30 s. Use nonnegative timeouts. Callbacks cannot be preempted.
The last close interrupts cleaner checkout and waits for exit.
An active pass can finish. Choose an interruptible pool or allow
the checkout timeout.

Retry close after timeout or interruption, keeping the pool open.
Interrupted `close()` restores the interrupt flag and throws `TimeoutException`.
Clear the flag before retrying. `close(timeout)` propagates `InterruptedException`.
Check [departure failures](consuming.md#assignment-callbacks).

## Crash and failover

Fence the old primary before promotion. Route every loan to the writable
primary, for example `jdbc:postgresql://db1,db2/orders?targetServerType=primary`.
The driver cannot prevent two primaries. Standby polls fail and lookups
can be stale. Allow for promotion, retries and pool reconnection.
`hostRecheckSeconds` affects selection without guaranteeing recovery time.

Retry failed polls. A changed server start time forces rejoin without
waiting for lease expiry. Buffered records may arrive but their acknowledgements
fail. Discard state on loss. Rebuild on assignment from surviving positions.
If the join vanished, a surviving reader replays retained history for missing positions.

**Asynchronous promotion can lose confirmed messages, positions and effects.**
Offsets may be reused. Identify external work by stable event ID.
Keep `synchronous_commit=on`. Otherwise a backend crash can lose confirmed
work without changing server start time.

Promote a synchronous standby that durably received confirmed work.
Preserve JDBC warnings, including on your own commits. A cancelled replication
wait can leave data only on the old primary. `publish` and `send` report
`UNKNOWN` for that warning or an opaque `01000`. Positions can succeed
locally and replay after promotion.

## PgBouncer transaction pooling

Keep transactions on one primary backend. With PgBouncer 1.26.2 and
pgJDBC 42.7.14 these settings supported 15 clients on three connections.

```ini
[pgbouncer]
pool_mode = transaction
max_prepared_statements = 100
ignore_startup_parameters = extra_float_digits
```

Keep the default driver threshold with tracking. Exposed `PGStatement`
reads prepare on first use for binary arrays with a positive threshold.
Other wrappers keep their threshold. With `max_prepared_statements = 0`
set `prepareThreshold=0`. Test cancellation through your proxy.

Keep settings transaction-local. JDBC `setTransactionIsolation` and
`setReadOnly`, even through pool defaults or Spring, can leak to another
client. Poll rejects wrong isolation. For other work issue
`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`
immediately after `BEGIN` in your own transaction.

## Distance and memory

Budget one fetch per reader plus a crossing row (up to 4 MiB).
A record counts at least 64 bytes. Paused partitions can buffer another
`fetchMaxBytes` in total. Larger suffixes may be fetched again.
Allow for driver buffers, decoded data, batches and partition maps.
Bound immediate callers including interrupted waits, retained receipts
and observer stages. Each immediate call can copy a full
[publication](publishing.md#records-and-routing) before admission.

A 10 ms round trip per commit alone limits 500-record polls to
50,000 records/s. Combine plain acknowledgements only if more replay
is acceptable. Increase send concurrency only with spare connections.

## Settings

Use `TopicConfig(name, partitions)` and `ConsumerConfig(groupId)`.
`PublisherConfig` and `MaintenanceConfig` are optional.
Names take 1–249 ASCII letters, digits, dots, underscores or hyphens
except `.` and `..`. The four config classes copy options on return.
Use `ConsumerConfig("orders") { maxPollRecords = 1000 }` or
`new ConsumerConfig("orders", o -> o.setMaxPollRecords(1000))`.
Times use `java.time.Duration`.

| Topic option | Default | Choose at creation |
|---|---|---|
| partitions | required | Positive, fixes parallelism |
| cleanupPolicy | DELETE | [History or state](rebuilding.md) |
| retention | 7 days | Age window |
| minCompactionLag / maxCompactionLag | 0 / 7 days | Protect recent changes / turn quiet segments |
| minCleanableDirtyRatio | 0.5 | [Early rotation](rebuilding.md#when-does-compaction-run) |
| deleteRetention | 1 day | Time to recover markers |
| segments | 8 | 3–32,767 subject to server resources |
| maxMessageBytes | 1 MiB | 1 byte–4 MiB including key and encoded headers |
| partitioner | MURMUR2 | MURMUR3 for existing mappings |
| compression | LZ4 | OFF if unavailable or ineffective |
| keyLookup | true | Disable to save index space |

| Handle option | Default | Change when |
|---|---|---|
| Consumer autoOffsetReset | LATEST | Include earlier records with EARLIEST |
| maxPollRecords | 500 | Balance commits and processing, 1–8,192 |
| fetchMaxBytes | 1 MiB | Increase for distant reads, positive |
| fetchMaxWait | 500 ms | Reduce idle delay |
| sessionTimeout / maxPollInterval | 45 s / 5 min | Allow for delays / processing |
| Publisher linger / maxBlock | 5 ms / 1 min | Adjust send batching / admission wait, zero allowed |
| batchSize | 16 KiB | Wake idle sender, 1 byte–16 MiB |
| bufferMemory | 32 MiB | Limit send bytes, positive |
| maxInFlightRequests / maxInFlightPerPartition | 2 / 5 | Limit simultaneous send topics / shared immediate writes, positive |
| traceHeaders | true | Disable [injection](observability.md#what-a-trace-header-costs) |
| automaticCleanup | true | Move publisher and consumer cleanup elsewhere |
| Maintenance passTarget | requestTimeout / 4 | Round down to ≥1 ms. Set 1 ms through requestTimeout |
| interval | 5 s | Change idle checks, positive through one day |
| openTelemetry | global | Supply an [instance](observability.md) |
| requestTimeout | 30 s | Allow 1–2,147,483,647 ms |

Use whole milliseconds for request timeouts and maintenance pass targets.
Consumer `fetchMaxWait`, `sessionTimeout` and `maxPollInterval` take
whole milliseconds from 1 ms through one day.

### Changing and removing

Use the schema owner at READ COMMITTED. Limit lock waits with
`SET lock_timeout = '2s'` because new work queues behind a waiting deletion.

```sql
UPDATE jpgmq.topics SET retention_millis = 172800000, max_message_bytes = 2097152
WHERE name = 'events';
```

| Change | Effect |
|---|---|
| `retention_millis`, `delete_retention_millis`, `min_compaction_lag_millis`, `max_compaction_lag_millis`, `min_cleanable_dirty_ratio` | Cleanup uses the new values on its next pass, possibly an hour later. Shorter retention can remove unread messages. |
| `cleanup_policy` between `COMPACT` and `COMPACT_DELETE` | Keep the minimum lag within retention for `COMPACT_DELETE`. |
| `max_message_bytes` (up to 4 MiB) | Reopen the topic. Old handles keep their limit. |
| Id, name, partitions, partitioner, segments, compression, key lookup, switching to or from `DELETE` | Fixed at creation. For more partitions, create a second topic, stop publishing, drain the first, then switch both sides. |
| `SELECT jpgmq.delete_group('billing')` | Both forms refuse any live member. A new group uses `autoOffsetReset`. Use `jpgmq.delete_group('billing', 'events')` to forget only that topic’s positions. |
| `SELECT jpgmq.delete_topic('events')` | Refuses live subscriptions until consumers close or leases expire. Removes all messages and positions here. Cleanup skips the locked topic and stops tracking it. |

Stop publishers before deleting a topic, since even a successful write
can disappear with it. Reopen a recreated topic and replace old consumers.
Old publishers using the original handle fail, and a stale subscription
can stop polling across topics. Services that call `createTopic` on every
start must match changed settings or startup fails.

## Database rights

Have an administrator run `CREATE ROLE jpgmq_app;` and grant that role
to the service login. Allow CONNECT. Use one non-superuser owner for
initialization and topic creation. Reserve schema CREATE for this owner.
Keep pg_catalog first and untrusted writers out of search paths.
These grants assume default EXECUTE for lookup functions.

Use `openTopic` at runtime. Grant application effects separately.
Both cleanup procedures run with owner rights across all topics.
For a dedicated cleaner grant only USAGE and procedure EXECUTE.
For roles without procedure access disable [automatic cleanup](cleanup.md#give-cleanup-its-own-pool).
Runtime roles can read all topics and change shared heads and positions.
Separate databases isolate untrusted services.

As owner run after initialization, before creating topics.

```sql
-- Open existing topics
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_app;
GRANT SELECT ON jpgmq.topics, jpgmq.heads, jpgmq.floors TO jpgmq_app;
-- Publish
GRANT UPDATE(next_offset, first_append) ON jpgmq.heads TO jpgmq_app;
-- Consume and acknowledge
GRANT SELECT, INSERT, UPDATE ON jpgmq.groups, jpgmq.assignments TO jpgmq_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON jpgmq.members TO jpgmq_app;
-- Run cleanup as owner
GRANT EXECUTE ON PROCEDURE jpgmq.maintain, jpgmq.cleanup_report TO jpgmq_app;
-- Future topic tables, including latest
ALTER DEFAULT PRIVILEGES IN SCHEMA jpgmq GRANT SELECT, INSERT ON TABLES TO jpgmq_app;
```

### A read-only role

Create `jpgmq_reader` the same way. As owner grant [lookups and views](looking-inside.md)
at the same point. This exposes every message.

```sql
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_reader;
GRANT SELECT ON jpgmq.topics, jpgmq.heads, jpgmq.floors TO jpgmq_reader;
GRANT SELECT ON jpgmq.topic_overview, jpgmq.partitions, jpgmq.consumer_lag,
    jpgmq.cleanup, jpgmq.compaction TO jpgmq_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA jpgmq GRANT SELECT ON TABLES TO jpgmq_reader;
```

Default privileges affect only new tables and views. For existing topics,
grant the same access on their log, partitions, message view and, where
present, latest table. For cleanup alone grant only schema USAGE and SELECT on `jpgmq.cleanup`.
