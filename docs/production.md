# Running in production

Use JDK 25 and one durable PostgreSQL 18+ primary at READ COMMITTED.
Keep synchronous commits enabled. Size the pool for **concurrent** users,
including unrelated application work. Set finite checkout, connect and
server statement timeouts. Choose a pool that interrupts checkout promptly.
The last close interrupts a waiting cleaner and waits for its thread to exit.
An active pass can finish. If the driver ignores interruption, checkout
can still take its configured timeout. Keep the pool open after any close
timeout. jpgmq closes its loans. You close the pool.

| Handle | Simultaneous connections |
|---|---|
| Consumer | One for foreground work and one for heartbeat. A single slot works if transactions finish promptly. |
| Publisher | One per running `publish` statement, including interrupted waits, plus up to `maxInFlightRequests` for sends. Calls queued behind a partition use none. Caller transactions use their own connection. |
| Automatic cleanup or Maintenance | One shared loan per DataSource object, returned between steps. |
| Initialization | Run separately with an owner data source. Allow Flyway multiple connections and session affinity. |

A held partition can occupy up to `maxInFlightPerPartition` connections
per publisher for shared `publish` statements (default 5). If transactions
can hold partitions for a long time, set this below the pool size. Use
1 for a pool of two. Allow separately for the holder itself, other
publishers and sends. Multi-partition lists and calls over 4,096 records
or 8 MiB can each take another connection, even on that partition.
More places help overlap round trips to a distant database. Fewer let
more calls gather into each shared statement.

Reserve a second slot for overlapping cleanup or renewal, and a third for
simultaneous foreground, heartbeat and cleanup requests. Schedule enough
headroom for the longest transaction and pool queue. For tighter isolation
disable automaticCleanup on all publishers and consumers and use a separate
Maintenance pool. See [cleanup scheduling](cleanup.md).

Both pool auto-commit defaults work. Return clean, writable connections.
Use a separate publisher per database and role. Shared workers do not
inherit the caller's thread locals. For request-specific database state,
use `publish(connection, records)`.
Never wait for a second loan while holding the last one. Publish inside
effects with the supplied connection. Keep blocks short enough for the
lease even if checkout delays renewal. A stalled transaction can stop
other work on a small pool.

## Long transactions

An open transaction or old snapshot can keep PostgreSQL from removing old
row versions. Tables and indexes grow and each update to a busy partition,
group or compacted `latest_<id>` table can take longer. Once the
transaction ends and vacuum runs, lookups and folds return to normal cost
and PostgreSQL reuses the freed space for later updates without growing
further, but it does not return the file space to the operating system by
itself, and a taller bloated offset index on `latest_<id>` can add pages
to rebuilds. Without stopping the application, `REINDEX TABLE CONCURRENTLY
jpgmq.latest_<id>` shrinks bloated indexes online and restores rebuild
page counts. Returning heap space to the operating system can require a
table rewrite. Even an online rewrite with `pg_repack` takes an
`ACCESS EXCLUSIVE` lock briefly at the start and end. We have not tested
`pg_repack` with jpgmq. In `pg_stat_activity`,
sort by `xact_start` with the oldest first. Look for an old `backend_xmin`
and sessions `idle in transaction`. Check with the owner before
interrupting a backup, report or application transaction. Commit or roll
back promptly when the work is finished.

## Timeouts and shutdown

`requestTimeout` (30 s by default) requests cancellation per library
statement on a borrowed connection. It does not bound a complete call.
A call may include a wait for a partition, several loans, recovery,
callbacks or an earlier queued read. Bound each pool checkout, socket and
application callback separately.

An immediate batch can wait up to one `requestTimeout` for a place on
its partition. An expired wait fails as `NOT_COMMITTED` before checkout.
A late joiner inherits the remaining wait and can fail in less than a
full `requestTimeout`. Then allow one pool checkout and one statement
with its own timeout. The budget through a cancellation request is
`2 × requestTimeout + checkout timeout`. With 30 s requests
and 5 s checkout, allow 65 s plus scheduling, driver work and the
cancellation and socket waits below.
Independent lists skip the partition wait.

A virtual thread calls JDBC `Statement.cancel()` through the pool wrapper.
Simultaneous timeouts can open simultaneous cancel connections. Allow for
that burst and check that your proxy forwards cancels. Before returning a
statement, jpgmq disarms its timer or waits for its cancel to finish.
A confirmed rejection (`57014`) means the statement failed. A write that
finished first can succeed. A lost response can leave the outcome unknown.
Follow the [publisher](publishing.md) and [consumer](consuming.md) recovery rules.

The socket read timeout adds three seconds for a possible one-second TCP
retransmission, the cancel exchange and the server reply. It also covers
JDBC commit and rollback. A shorter pool socket limit wins. To leave room,
jpgmq cancels at the earlier of the requested time and the socket limit
minus one quarter (up to three seconds earlier). Very short limits leave
little or no margin. Existing driver query timeouts still apply. Caller
connections and effects code retain their own timeouts.

With pgJDBC's default `cancelSignalTimeout` of 10 s, a silent link can
take about 40 s at the default request timeout (11 s at a 1 s timeout).
The socket and cancel waits overlap. The driver allows 10 s each to
connect and to read the cancel response, so a slow connection followed
by silence can take up to about 50 s in total (21 s at 1 s). Keep both
timeouts finite and configure TCP keepalives. These estimates exclude
scheduling, name resolution, blocked writes, repeated successful reads,
pool checkout and other statements in the same operation.

Set a server-side `statement_timeout` as a backstop if a cancel cannot reach
the server. On supported systems consider
[client_connection_check_interval](https://www.postgresql.org/docs/18/runtime-config-connection.html#GUC-CLIENT-CONNECTION-CHECK-INTERVAL)
so PostgreSQL can notice a closed socket during a query, including a lock
wait. Detection requires the kernel to see the disconnect. A silent link
or a live proxy can hide it. No timeout can undo an already committed write.
Bound retries and reconcile uncertain results.

All handles support `close()` and `close(timeout)`. The default wait is
30 seconds, also for publisher `flush`. Neither can preempt application
callbacks on the caller’s thread. An interrupted `close()` restores the thread’s
interrupt flag and throws `TimeoutException`. The timed overload propagates
`InterruptedException`. On timeout or interruption, retry close
before shutting down the pool. A consumer can also report a failed leave.
See [consumer shutdown](consuming.md#assignment-callbacks) and
[publisher shutdown](publishing.md#gathering-messages).

## Crash and failover

Route every application loan to the writable primary. For example, use
`jdbc:postgresql://db1,db2/orders?targetServerType=primary` with pgJDBC.
Fence the old primary before promoting a standby. A driver can select a
primary when connecting. It cannot prevent two servers accepting writes.

Retry failed polls. After a restart or promotion, consumers detect the
changed PostgreSQL start time, drop the old membership and rejoin without
waiting for a lease. An already fetched page can still reach the application,
but the new primary refuses its acknowledgement. In `onPartitionsLost`,
discard in-memory state and start rebuilding it from the surviving history
when `onPartitionsAssigned` runs. Delivery resumes from the
new primary’s saved position. If the join itself vanished, a surviving
consumer replays the retained history for partitions without a position.

**Asynchronous promotion can lose confirmed messages, positions and effects.**
Offsets can be reused. Never treat an offset saved outside the database as
proof after failover. Reconcile uncertain results by stable event ID.
Keep `synchronous_commit=on`. With it off, a backend crash can lose confirmed
work while the postmaster keeps running, so its start time cannot reveal the loss.

Promote a synchronous standby that durably received the confirmed work.
Preserve JDBC statement warnings. Cancelling a replication wait can leave
a message only on the old primary. `publish` and `send` report `UNKNOWN` for
that warning or an opaque `01000` warning. Positions can succeed locally
and replay after promotion. Check caller-owned commits for warnings too.

Polls on a standby fail and SQL lookups there can return stale data.
Use the primary for current data. Recovery time includes promotion, pool
reconnection and retries. pgJDBC’s `hostRecheckSeconds` affects host selection
without setting a recovery deadline.

## PgBouncer transaction pooling

Keep each transaction on one backend on the writable primary. We tested
PgBouncer 1.26.2 and pgJDBC 42.7.14 with 15 clients sharing three server
connections. Apply these settings to your existing pool.

```ini
[pgbouncer]
pool_mode = transaction
max_prepared_statements = 100
ignore_startup_parameters = extra_float_digits
```

With tracking enabled, keep the driver's default preparation threshold.
With `max_prepared_statements = 0`, add `prepareThreshold=0` to the JDBC
URL. When the statement exposes pgJDBC's `PGStatement` and the threshold
is positive, jpgmq prepares the read on first use for binary arrays.
Other wrappers keep their configured threshold.

Keep settings local to each application transaction. JDBC
`Connection.setTransactionIsolation` and `Connection.setReadOnly` can change
backend session settings, including through pool defaults or Spring’s
`@Transactional(isolation = …)`. The setting can reach another client and
a reset can land on a different backend. Every jpgmq poll that finds the
wrong isolation level refuses it and names the level. For application work
that needs different settings, make
`SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY` the first
statement after `BEGIN` in your own transaction. Keep jpgmq
on writable READ COMMITTED connections.

Check cancellation through your deployment. In both modes a request
timeout cancelled the blocked write while neighbouring queries finished.
Run `Jpgmq.initialize` through a direct owner pool for Flyway's session
state. Fresh migration and validation passed through both configurations
in isolation, which does not guarantee session affinity under load.

## Distance and memory

A backlog poll drains memory until another read or ownership check is due.
At 10 ms per trip, 500 records and one commit per poll, even free local
processing cannot exceed 50,000 records/s. Increase the poll size or
commit several batches together if replaying more after failure is acceptable.
For many independent send topics, increase concurrency only with spare
connections. Only an idle publisher dispatches early at the byte target.
Longer linger lets spare workers gather more of a burst before writing.

Budget one fetch per consumer plus one crossing row (at most 4 MiB).
When using pause, allow another fetchMaxBytes across paused partitions.
The 1 MiB default can cover several polls of small messages and matches
the normal maximum row size. Try a larger budget on distant links with
large records. Each record counts for at least 64 bytes.
Allow extra space for pgJDBC, decoded arrays and headers, outstanding
batches and partition maps. Each publisher charges its send buffer for
payload, encoded headers and 64 bytes per message, including work in flight.
Immediate calls can each snapshot another 16 MiB before admission.
Bound concurrent callers (including pending results after interruption),
retained receipts and observer stages separately.

## Settings

Use `TopicConfig(name, partitions)` at creation, `ConsumerConfig(groupId)`
for each reader and optional `PublisherConfig` or `MaintenanceConfig` for
the other handles. All four copy their settings when the block returns. Use `ConsumerConfig("orders") { maxPollRecords = 1000 }` in Kotlin
or `new ConsumerConfig("orders", o -> o.setMaxPollRecords(1000))` in Java.
Durations use `java.time.Duration`. Kafka names indicate the closest match.
`sessionTimeout`, `maxPollInterval` and `fetchMaxWait` take positive whole milliseconds up to
one day. `linger` and `maxBlock` can be zero. [Compaction](compaction.md)
explains topic duration constraints. The publisher settings below govern
`send` except for telemetry, cleanup, `maxInFlightPerPartition` and `requestTimeout`.

| Setting | Kafka | Default | Change when |
|---|---|---|---|
| Topic name, partitions | topic, partitions | required | Choose identity and parallelism at creation. |
| retention | retention.ms | 7 days | History must last longer or use less space. |
| cleanupPolicy | cleanup.policy | DELETE | Use COMPACT or COMPACT_DELETE for [keyed state](compaction.md). |
| minCompactionLag | min.compaction.lag.ms | 0 | Preserve recent log rows longer. |
| maxCompactionLag | max.compaction.lag.ms | 7 days | Turn quieter topics sooner. |
| minCleanableDirtyRatio | min.cleanable.dirty.ratio | 0.5 | Balance outstanding work against repeated writes. |
| deleteRetention | delete.retention.ms | 1 day | Allow longer to observe delete markers. |
| segments | — | 8 | Trade extra retention of 1 / (segments − 2) for more tables. |
| maxMessageBytes | max.message.bytes | 1 MiB | Enforce smaller records or permit up to 4 MiB including keys and encoded headers. |
| partitioner | partitioner.class | MURMUR2 | Use MURMUR3 for an existing key mapping. |
| compression | compression.type | LZ4 | Choose OFF if LZ4 is unavailable or data is incompressible. |
| keyLookup | — | true | Save index space if key searches are rare. |
| Consumer groupId | group.id | required | Independent readers use different groups. Members of one group share partitions. |
| autoOffsetReset | auto.offset.reset | LATEST | Choose EARLIEST for first join from retained history. Expiry always requires a decision. |
| maxPollRecords | max.poll.records | 500 | Trade commit frequency against processing time, up to 8,192. |
| fetchMaxBytes | fetch.max.bytes | 1 MiB | Increase on distant links or reduce for many readers. |
| fetchMaxWait | fetch.max.wait.ms | 500 ms | Shorten idle polling pauses for quieter topics. |
| sessionTimeout | session.timeout.ms | 45 s | Allow for network and pool delays or accelerate takeover. |
| maxPollInterval | max.poll.interval.ms | 5 min | Match the slowest processing between polls. |
| Publisher linger | linger.ms | 5 ms | Wait longer to gather sparse sends. |
| batchSize | batch.size | 16 KiB | Raise the ready threshold for bursts. |
| bufferMemory | buffer.memory | 32 MiB | Allow more queued sends or constrain memory. |
| maxBlock | max.block.ms | 1 min | Limit time waiting for send buffer space. |
| maxInFlightRequests | max.in.flight.requests.per.connection | 2 | Limit parallel send topics. |
| maxInFlightPerPartition | — | 5 | Limit shared `publish` statements on each partition. Use a positive integer. |
| automaticCleanup | — | true | Both PublisherConfig and ConsumerConfig participate by default. |
| Maintenance passTarget | — | requestTimeout / 4 | Round down to at least 1 ms. Choose positive whole milliseconds up to requestTimeout. |
| Maintenance interval | — | 5 s | Look for due topics more often for short retention. |
| openTelemetry | — | global instance | Each handle can have its own. See [observability](observability.md). |
| Publisher traceHeaders | — | true | Disable to save the bytes of [trace headers](observability.md#what-a-trace-header-costs). |
| requestTimeout | request.timeout.ms | 30 s | Request cancellation per statement in positive whole milliseconds. |

## Several services in one database

Use one role per service. Give each the common metadata grants below and
restrict the DO loop to its own topics, for example with
`WHERE name IN ('orders', 'returns')` before `LOOP`. Run the grants again
for new topics. The metadata tables and views are shared. These grants
are for trusted services and allow changes to shared state. Use separate
databases when services need stronger isolation.

Each automatic worker skips topics outside its cleanup grants. Cleanup
needs TRUNCATE on **every** leaf, plus SELECT on the parent and SELECT,
INSERT, UPDATE and DELETE on the latest table for compacted topics.
If no active role has the full set, overdue work remains in
`jpgmq.cleanup`. Check for `no progress` and restore the grants.

All services share one automatic pass and its rest. If that cannot keep
up, open Maintenance on a dedicated pool for the topics that need it.
It can clean during the automatic rest or work on another topic at the
same time. More workers cannot split one topic. On a saturated server
they may make foreground delays worse. To move all cleanup off application
pools, disable automaticCleanup on every publisher and consumer.

## Database rights

Use a separate owner for `Jpgmq.initialize` and `createTopic`. Give the
runtime role CONNECT on this database and the following grants as owner.
Open topics with `Jpgmq.openTopic(connection, "events")`. Run the DO block
again in the creation transaction for later topics. It grants parent
access for publish and consume, and leaf TRUNCATE for cleanup. Grant
table-level SELECT on the log parent so a compacted reader can take
ACCESS SHARE locks when retrying a suspected log hole. A reader also
needs SELECT on floors and the topic's latest table. Omit
cleanup rights if another trusted process runs maintenance. Only grant
that role to trusted applications. It can truncate live data directly
and modify retained state. People and monitors get the
[read-only role](#a-read-only-role) instead.

The role needs UPDATE on one groups column to lock the group. Identity
columns need no explicit sequence grants. Grant access to application
tables used in effects separately.

```sql
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_app;
GRANT SELECT ON jpgmq.topics, jpgmq.heads TO jpgmq_app;

-- Publish
GRANT EXECUTE ON FUNCTION jpgmq.check_publish(bigint, integer) TO jpgmq_app;
GRANT UPDATE(next_offset, first_append) ON jpgmq.heads TO jpgmq_app;

-- Consume
GRANT SELECT ON jpgmq.floors TO jpgmq_app;
GRANT EXECUTE ON FUNCTION jpgmq.find_topic,
    jpgmq.offsets_for_times(text, integer[], timestamptz[]) TO jpgmq_app;
GRANT SELECT, INSERT(name), UPDATE(name) ON jpgmq.groups TO jpgmq_app;
GRANT SELECT, INSERT(group_id, member_id, topics, lease_until), DELETE,
    UPDATE(lease_until, rebalance) ON jpgmq.members TO jpgmq_app;
GRANT SELECT, INSERT(group_id, topic_id, partition_id, position, started_at, start_target, eligible, restarts),
    UPDATE(member_id, next_member_id, generation, position, started_at, start_target, eligible, restarts, boundary_seek)
    ON jpgmq.assignments TO jpgmq_app;

-- Clean up
GRANT SELECT ON jpgmq.cleanup TO jpgmq_app;
GRANT EXECUTE ON PROCEDURE jpgmq.maintain, jpgmq.cleanup_report TO jpgmq_app;
GRANT EXECUTE ON FUNCTION jpgmq.can_clean, jpgmq.next_rest, jpgmq.rest_delay TO jpgmq_app;
GRANT EXECUTE ON FUNCTION jpgmq.fold_end, jpgmq.fold, jpgmq.should_turn,
    jpgmq.next_expiry, jpgmq.expire_prefix TO jpgmq_app;
GRANT SELECT, UPDATE(compacted_to, forgotten_to, expired_to, waiting_since, live_keys,
    marker_seen_to, marker_seen_at, fold_error, fold_failures, fold_retry_at) ON jpgmq.floors TO jpgmq_app;
GRANT UPDATE(segment, segment_start, first_append) ON jpgmq.heads TO jpgmq_app;
GRANT SELECT, UPDATE(pass_number, rest_until, looked_at, reported_at) ON jpgmq.cleanup_clock TO jpgmq_app;
GRANT UPDATE(seen_waiting, rest_factor, last_fold, first_segment, write_segment, next_partition, opened_at, next_run,
    last_attempt, error_since, expiry_due, last_error, failures, blocked_on, blocked_since, attempts, next_phase, fold_partition,
    marker_partition, age_partition, pass_limit, expiry_limit, idle_minutes, idle_leaf, idle_inserts) ON jpgmq.topics TO jpgmq_app;
GRANT SELECT, INSERT(topic_id, number), DELETE, UPDATE(closed_at, ends) ON jpgmq.segments TO jpgmq_app;

DO $$
DECLARE t record;
BEGIN
    FOR t IN SELECT id, slots, cleanup_policy FROM jpgmq.topics LOOP
        IF t.cleanup_policy <> 'DELETE' THEN
            EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON jpgmq.latest_%s TO jpgmq_app', t.id);
        END IF;
        EXECUTE format('GRANT INSERT(slot, partition_id, base_offset, last_offset,
            bytes, keys, vals, headers, key_prints) ON jpgmq.log_%s TO jpgmq_app', t.id);
        EXECUTE format('GRANT SELECT ON jpgmq.log_%s TO jpgmq_app', t.id);
        FOR i IN 0..t.slots - 1 LOOP
            EXECUTE format('GRANT TRUNCATE ON jpgmq.log_%s_%s TO jpgmq_app', t.id, i);
        END LOOP;
    END LOOP;
END $$;
```

### A read-only role

This role can use every view and function for [looking inside](looking-inside.md)
and change nothing. It can read all stored messages. The functions run with
the rights of their caller. Repeat the DO block for later topics. An
application that looks inside as well can be granted this role.

```sql
GRANT USAGE ON SCHEMA jpgmq TO jpgmq_reader;
GRANT SELECT ON jpgmq.topics, jpgmq.heads, jpgmq.floors TO jpgmq_reader;
GRANT SELECT ON jpgmq.topic_overview, jpgmq.partitions, jpgmq.consumer_lag,
    jpgmq.cleanup, jpgmq.compaction TO jpgmq_reader;
GRANT EXECUTE ON FUNCTION jpgmq.utf8, jpgmq.expand_messages,
    jpgmq.find_topic, jpgmq.find_key, jpgmq.read_messages,
    jpgmq.messages_for_key(text, bytea, integer), jpgmq.messages_for_key(text, text, integer),
    jpgmq.latest_value(text, bytea), jpgmq.latest_value(text, text),
    jpgmq.message_at, jpgmq.latest_messages, jpgmq.messages_since,
    jpgmq.offsets_for_times(text, integer[], timestamptz[]),
    jpgmq.offsets_for_times(text, timestamptz, integer) TO jpgmq_reader;

DO $$
DECLARE t record;
BEGIN
    FOR t IN SELECT id, name, cleanup_policy FROM jpgmq.topics LOOP
        EXECUTE format('GRANT SELECT ON jpgmq.log_%s, jpgmq.%I TO jpgmq_reader', t.id, CASE WHEN length(t.name)<=54
            THEN 'messages_'||t.name ELSE 'messages_'||left(t.name,53-length(t.id::text))||'$'||t.id END);
        IF t.cleanup_policy <> 'DELETE' THEN
            EXECUTE format('GRANT SELECT ON jpgmq.latest_%s TO jpgmq_reader', t.id);
        END IF;
    END LOOP;
END $$;
```

[Observability](observability.md#the-whole-database) has queries and alerts
for a monitor.

A monitoring role needs only USAGE on schema jpgmq and SELECT on
jpgmq.cleanup to check overdue work. The cleanup role also needs this view
for periodic warnings. Roles limited to publishing or consuming should set
automaticCleanup to false and arrange a worker with the cleanup grants.
Repeat topic-specific grants after creating topics. Without a worker
retention and compaction stop until one returns.
