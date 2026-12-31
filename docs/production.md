# Running in production

## Startup

Use JDK 25 and a durable PostgreSQL 18+ primary at READ COMMITTED.
Run `Jpgmq.initialize` as the [schema owner](#database-rights) before
opening topics. Use a direct pool that keeps each connection on one
server session. Flyway needs several connections. Concurrent starts
wait their turn, retrying the lock about once a second without a limit.
On PostgreSQL 19, expect a warning that Flyway has not verified that server version.

Run your application’s Flyway migrations separately. If two migrations
start together in one JVM, either can use the other’s lock retry setting.
An application migration could wait indefinitely or jpgmq could give up
early. See [Spring Boot](spring.md) and [rolling upgrades](troubleshooting.md#a-new-version).

For SQLSTATE `42501`, check which role owns the schema. For timeouts
check blocking locks before increasing `requestTimeout`. PostgreSQL
also enforces `statement_timeout`. Repeat `createTopic` only with the same
definition.

## Size the pool

Count simultaneous users, including other applications. A loan is one
connection borrowed from the pool. Never wait for a second connection
while holding the last one. Supply clean writable connections. Either
pool auto-commit default works.

| User | Simultaneous connections |
|---|---|
| Consumer | Allow one for polls and commits and one for the heartbeat that renews ownership. One slot can work for short transactions. Allow three with cleanup. |
| Publisher | One per running `publish` statement including interrupted waits, plus up to `maxInFlightRequests` sends. Caller transactions supply their own. |
| [Cleanup](cleanup.md) | One shared per DataSource object, returned between steps. |

If one transaction locks a partition, other writes to that partition
can occupy every connection waiting for it. With two pool connections,
set `maxInFlightPerPartition` to 1 to leave one for another partition.
Count the transaction holding the lock, other publishers and sends
separately. The quick start uses the default of 5 with a pool of 5
because it runs only one publish at a time.
Multi-partition lists and calls over 4,096 records or 8 MiB each use
their own connection. A call queued for a partition needs none.
Raising the limit overlaps more round trips.
Lowering it lets more calls share a statement.

Separate publishers by database and role. Workers do not inherit thread
locals. For request-specific state supply your own connection.
Finish transactions well inside `sessionTimeout` to leave time for delayed
heartbeats to renew the consumer’s lease (its right to keep reading).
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
limits. `requestTimeout` requests cancellation for each statement on a
connection jpgmq borrows. It cannot bound a call with multiple statements,
loans, recovery or queued reads. Set your own limits on caller connections
and on SQL in commit blocks.

| Allow for | Budget |
|---|---|
| Shared publish | Allow up to one request timeout in the partition queue, then checkout and another request timeout. Later calls joining the batch get only the remaining wait. Expiry before checkout gives `NOT_COMMITTED`. Lists that run alone skip the queue. |
| Heartbeat | jpgmq takes the shorter of `requestTimeout` and half the [heartbeat interval](consuming.md#changing-members), rounded down to whole milliseconds with a 1 ms minimum (default 7.5 s). Keep checkout well below the interval or even a retry may arrive too late. |
| Socket read including commit and rollback | With a 30 s request, jpgmq sets a 33 s socket limit and asks to cancel the statement at 30 s. With an 8 s pool limit it keeps 8 s and asks at 6 s. Driver query limits still apply. |

The socket limit is the shorter of the pool limit and `requestTimeout`
plus 3 s. Reserve a quarter of that limit (at most 3 s) for cancellation.
Request cancellation when the remaining budget runs out or at
`requestTimeout`, whichever comes first.

Allow extra connections for simultaneous cancellations. Check that your
proxy forwards them. Once a cancellation starts, jpgmq waits for it.
pgJDBC’s default `cancelSignalTimeout` allows 10 s each to connect and read, overlapping socket waits.
With 30 s requests allow about 40–50 s on a silent link (11–21 s
with 1 s requests), excluding checkout, scheduling, DNS, blocked writes
and repeated reads. Configure TCP keepalives. PostgreSQL
[disconnect checks](https://www.postgresql.org/docs/18/runtime-config-connection.html#GUC-CLIENT-CONNECTION-CHECK-INTERVAL)
require a kernel-visible disconnect. Silence or a proxy can hide it.
Confirmed cancellation (`57014`) rejects a statement. A write can finish
first. No timeout undoes a commit.

Close publishers, consumers and `Maintenance` instances before the pool.
`close()` and publisher `flush()` default to 30 s. Use nonnegative timeouts.
A timeout cannot stop a callback that has started.
Closing the last user of cleanup interrupts the worker if it is waiting
for a connection and waits for that worker to exit.
An active pass can finish. Choose an interruptible pool or allow
the checkout timeout.

Retry close after timeout or interruption, keeping the pool open.
Interrupted `close()` restores the interrupt flag and throws `TimeoutException`.
Clear the flag before retrying. `close(timeout)` propagates `InterruptedException`.
Check [departure failures](consuming.md#assignment-callbacks).

## Backup and restore

A `pg_dump` of the whole `jpgmq` schema keeps retained messages, group positions,
compaction state and migration history. Include your application tables in the
same run so database effects and acknowledgements share one snapshot. A full
database dump includes both. Messages committed after the snapshot are absent.

Restore into an empty database with the required roles in place. Check ownership
and grants, run `Jpgmq.initialize` as the schema owner and verify the saved
positions before restarting clients. Reconcile any external effects that replay
could repeat.

## Crash and failover

Prevent writes to the old primary before promotion. Route every
connection to the writable primary, for example
`jdbc:postgresql://db1,db2/orders?targetServerType=primary`.
The driver cannot prevent two primaries. Standby polls fail and lookups
can be stale. Allow for promotion, retries and pool reconnection.
`hostRecheckSeconds` affects selection without guaranteeing recovery time.

Retry failed polls. When the server start time changes, the consumer
rejoins without waiting for its lease to expire. It can still deliver
buffered records from the old server, but their acknowledgements fail.
Discard local state when ownership is lost. On assignment rebuild from
the positions the new primary still has. If replication lost the group’s
initial positions, a consumer that lived through the change reads from
the beginning of retained history for those partitions, even with `LATEST`.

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

With prepared statement tracking enabled, keep the driver’s default
`prepareThreshold`. If this setting is positive and the wrapper lets
jpgmq reach pgJDBC’s `PGStatement`, jpgmq prepares polls on first use
so the driver can return binary arrays. Wrappers that hide `PGStatement`
keep their own threshold. If you disable tracking
(`max_prepared_statements = 0`), set `prepareThreshold=0` too.
Test cancellation through your proxy.

JDBC wrappers must support `PreparedStatement.execute()`, `getMoreResults()`
and `getResultSet()` for polls, `beginningOffsets`, commits and seeks.
The first result configures the planner for this transaction. The second
carries the page, offsets or write result in the same round trip.
`pg_stat_statements` therefore counts two statements for each of these calls.
For commits and seeks with a block, the settings apply only after the
block returns. They expire at commit or rollback.

With `prepareThreshold=-1`, the pool must let jpgmq unwrap
`org.postgresql.jdbc.PgConnection`. For these two-statement calls jpgmq
uses threshold 1 to avoid a pgJDBC result format mismatch. It restores
the connection settings before executing the statements. If your pool
hides the driver connection, use the default threshold or 1 instead.

Keep settings transaction-local. JDBC `setTransactionIsolation` and
`setReadOnly`, even through pool defaults or Spring, can leak to another
client. Poll rejects wrong isolation. For other work issue
`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY`
immediately after `BEGIN` in your own transaction.

## Distance and memory

Allow `fetchMaxBytes` per reader plus one last row that can take the
fetch over budget (up to 4 MiB more).
A record counts at least 64 bytes. Paused partitions can buffer another
`fetchMaxBytes` in total. The reader may fetch the rest again.
Allow for driver buffers, decoded data, batches and partition maps.
Limit concurrent `publish` calls, counting those that keep running after
an interrupted wait. Limit how many receipts and completion callbacks
you keep. Each immediate call can copy a full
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
| minCompactionLag / maxCompactionLag | 0 / 7 days | Protect recent changes / close a log table (segment) even on a quiet topic |
| minCleanableDirtyRatio | 0.5 | [Early rotation](rebuilding.md#when-does-compaction-run) |
| deleteRetention | 1 day | Time to see null values that mark deletions |
| segments | 8 | 3–32,767 reusable log tables, subject to server resources |
| maxMessageBytes | 1 MiB | 1 byte–4 MiB including key and encoded headers |
| partitioner | MURMUR2 | MURMUR3 for existing mappings |
| compression | LZ4 | OFF if unavailable or ineffective |
| keyLookup | true | Disable to save index space |

| Client option | Default | Change when |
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
| Maintenance passTarget | requestTimeout / 4 | Use whole milliseconds from 1 ms through `requestTimeout`. A 30 s timeout gives a 7,500 ms target by default, a quarter rounded down with a 1 ms minimum |
| interval | 5 s | Change idle checks, positive through one day |
| openTelemetry | global | Supply an [instance](observability.md) |
| requestTimeout | 30 s | Allow 1–2,147,483,647 ms |

Use whole milliseconds for request timeouts and maintenance pass targets.
Consumer `fetchMaxWait`, `sessionTimeout` and `maxPollInterval` take
whole milliseconds from 1 ms through one day.

### Changing and removing

Use the schema owner at READ COMMITTED. Limit lock waits with
`SET lock_timeout = '2s'` because new work queues behind a waiting deletion.
This example shortens the default retention to two days and sets the
message limit to 2 MiB. To change retention alone, omit the second assignment.

```sql
UPDATE jpgmq.topics SET retention_millis = 172800000, max_message_bytes = 2097152
WHERE name = 'events';
```

| Change | Effect |
|---|---|
| `retention_millis`, `delete_retention_millis`, `min_compaction_lag_millis`, `max_compaction_lag_millis`, `min_cleanable_dirty_ratio` | Cleanup uses the new values on its next pass, possibly an hour later. Shorter retention can remove unread messages. |
| `cleanup_policy` between `COMPACT` and `COMPACT_DELETE` | Keep the minimum lag within retention for `COMPACT_DELETE`. |
| `max_message_bytes` (up to 4 MiB) | Reopen the topic. Existing `Topic` objects keep their limit. |
| Id, name, partitions, partitioner, segments, compression, key lookup, switching to or from `DELETE` | Fixed at creation. For more partitions, create a second topic, stop publishing, drain the first, then switch both sides. |
| `SELECT jpgmq.delete_group('billing')` | Both forms refuse any live member. A new group uses `autoOffsetReset`. Use `jpgmq.delete_group('billing', 'events')` to forget only that topic’s positions. |
| `SELECT jpgmq.delete_topic('events')` | Refuses live subscriptions until consumers close or leases expire. Removes all messages and positions here. Cleanup skips the locked topic and stops tracking it. |

Stop publishers before deleting a topic, since even a successful write
can disappear with it. On a compacted topic, `delete_topic` can fail
immediately with SQLSTATE `55P03` while a lookup or cleanup holds the
latest values table. Stop the readers, let cleanup finish and retry.

Reopen a recreated topic and replace old consumers. Publishing and offset
lookups through the old `Topic` fail, and a stale subscription can stop
polling across topics. Services that call `createTopic` on every
start must match changed settings or startup fails.

## Database rights

An administrator runs this once for database `shop` and an existing
service login `billing`. Configure authentication separately. Use one
non-superuser login for setup. It needs CREATE on the database to create
and own the `jpgmq` schema. Only that owner should create objects in it.

```sql
CREATE ROLE jpgmq_owner LOGIN;
CREATE ROLE jpgmq_app;
GRANT CONNECT, CREATE ON DATABASE shop TO jpgmq_owner;
GRANT CONNECT ON DATABASE shop TO jpgmq_app;
GRANT jpgmq_app TO billing;
```

Run `Jpgmq.initialize` as `jpgmq_owner`. Apply the grants below as that
same owner, then call `createTopic` as owner. **If topics already exist,
also run the [existing topic grants](#existing-topics).** Keep `pg_catalog`
first and exclude schemas with untrusted writers from search paths.
The examples assume default EXECUTE rights for lookup functions.

### Application role

Services use `openTopic`. Grant access to their own application tables
separately. The role below can read all topics and change shared positions
and partition counters. Use separate databases for untrusted services.

```sql
-- Open topics
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_app;
GRANT SELECT ON jpgmq.topics, jpgmq.heads, jpgmq.floors TO jpgmq_app;
-- Publish
GRANT UPDATE(next_offset, first_append) ON jpgmq.heads TO jpgmq_app;
-- Consume and acknowledge
GRANT SELECT, INSERT, UPDATE ON jpgmq.groups, jpgmq.assignments TO jpgmq_app;
GRANT SELECT, INSERT, UPDATE, DELETE ON jpgmq.members TO jpgmq_app;
-- Let the application call cleanup, which runs with owner rights
GRANT EXECUTE ON PROCEDURE jpgmq.maintain, jpgmq.cleanup_report TO jpgmq_app;
-- Future topic tables and views created by this owner
ALTER DEFAULT PRIVILEGES IN SCHEMA jpgmq GRANT SELECT, INSERT ON TABLES TO jpgmq_app;
```

Both cleanup procedures act on all topics with the owner’s rights.
A dedicated cleaner needs only CONNECT, schema USAGE and EXECUTE on
both procedures. [Disable automatic cleanup](cleanup.md#give-cleanup-its-own-pool)
for publishers and consumers without EXECUTE.

### A read-only role

Have the administrator create `jpgmq_reader` like `jpgmq_app`, grant it
CONNECT and give it to your monitoring login. As schema owner grant
[lookups and views](looking-inside.md). This exposes every message.
For cleanup status alone, after CONNECT grant only schema USAGE and
SELECT on `jpgmq.cleanup`.

```sql
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_reader;
GRANT SELECT ON jpgmq.topics, jpgmq.heads, jpgmq.floors TO jpgmq_reader;
GRANT SELECT ON jpgmq.topic_overview, jpgmq.partitions, jpgmq.consumer_lag,
    jpgmq.cleanup, jpgmq.compaction TO jpgmq_reader;
ALTER DEFAULT PRIVILEGES IN SCHEMA jpgmq GRANT SELECT ON TABLES TO jpgmq_reader;
```

### Existing topics

Default privileges apply only to objects the owner creates afterwards.
For topics created earlier run the following as schema owner as well.
It covers each log, its segment tables, the message view and the table
of latest values if present. For `jpgmq_reader` run it with `SELECT`
instead of `SELECT, INSERT` and replace `jpgmq_app` with `jpgmq_reader`.

```sql
DO $$
DECLARE obj text;
BEGIN
    FOR obj IN
        SELECT relname FROM pg_catalog.pg_class
        WHERE relnamespace = 'jpgmq'::regnamespace AND relkind IN ('p','r','v')
          AND relname ~ '^(log_[0-9]+(_[0-9]+)?|latest_[0-9]+|messages_.+)$'
    LOOP
        EXECUTE format('GRANT SELECT, INSERT ON jpgmq.%I TO jpgmq_app', obj);
    END LOOP;
END $$;
```
