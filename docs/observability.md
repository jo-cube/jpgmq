# Observability

Use [OpenTelemetry](https://opentelemetry.io/docs/languages/java/) for this
process and [SQL](#the-whole-database) for all groups. jpgmq includes
only the API. It issues no instrumentation SQL and starts no exporters.
Ordinary provider failures warn once per loaded copy. JVM errors including
memory exhaustion can still interrupt work.

## Switching it on

Install the Java agent or register the global SDK **before constructing
handles**. Alternatively pass the same instance to each handle with
`openTelemetry = instance` or `o.setOpenTelemetry(instance)`.
[Spring Boot](spring.md#collect-metrics) may require a meter provider and
reader. With no instance or `OpenTelemetry.noop()` that handle reports nothing.

[Shared cleanup](cleanup.md) uses the controlling Maintenance instance’s
telemetry or, without one, the oldest open handle providing telemetry.
Look for scope `jpgmq` and library version. Names following the developing
[messaging conventions](https://opentelemetry.io/docs/specs/semconv/messaging/)
can change.

## Metrics

| Metric | Unit | Attributes | Meaning |
|---|---|---|---|
| `messaging.client.operation.duration` | s | operation, topic, group, error | Call duration |
| `messaging.client.sent.messages` | {message} | operation, topic | Confirmed writes |
| `messaging.client.consumed.messages` | {message} | operation, topic, group | Deliveries including repeats |
| `jpgmq.consumer.last_poll` | s | topic, group | Time since poll attempt |
| `jpgmq.consumer.lag` | {message} | topic, group | Last read head minus next local offset |
| `jpgmq.consumer.partitions` | {partition} | topic, group | Local assignments |
| `jpgmq.send.buffer.messages` | {message} | topic | Unfinished admitted sends |
| `jpgmq.send.buffer.size` | By | topic | Charged buffer bytes |
| `jpgmq.send.buffer.duration` | s | topic | Oldest send’s wait until batch taken |
| `jpgmq.cleanup.duration` | s | cleanup operation, topic, error | Step including connection |
| `jpgmq.cleanup.messages` | {message} | cleanup operation, topic | Folded, expired or emptied |
| `jpgmq.cleanup.overdue_topics` | {topic} | | Failing or five minutes overdue at last report |

`messaging.client` metrics carry `messaging.system.name=jpgmq` and
`messaging.operation.name`. Duration adds `messaging.operation.type`.
Topic, group and cleanup operation mean `messaging.destination.name`,
`messaging.consumer.group.name` and `jpgmq.cleanup.operation`.
Series grow with topics times groups. Attributes exclude message keys,
values, offsets, partitions, member IDs and error text.

The three duration histograms suggest second bounds of 0.005, 0.01,
0.025, 0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5 and 10.

Watch `last_poll` near `maxPollInterval`. It shows the longest elapsed
time per topic and group from the first attempt, including blocked polls.
Further attempts and buffered deliveries reset it. At the limit a reader
stops contributing partitions and lag but its clock continues. Other gauges
(partitions, lag, buffer messages and bytes, overdue topics) add across
handles. All end on close, even on timeout.

For slow writes check pool waits, locks, disk and standby commits.
If buffer duration exceeds `linger` regularly, consider more senders
with spare connections. For changes in lag or partition counts
[check the group](troubleshooting.md#my-consumer-is-behind).

### Operations

| Name | Type | What counts |
|---|---|---|
| `publish` | send | Whole call through result even after interrupted wait. |
| `send` | send | Batch from pickup. Pre-admission failure counts separately. Sends left buffered at close timeout fail their receipts without counting. |
| `publish_in_transaction` | send | Call only. Never counts as sent. Check `jpgmq.partitions.head` after caller commit. |
| `poll` | receive | Includes listener, rebalance and empty polls. Excludes pauses and wakeup, interruption or shutdown cancellations. Multi-topic duration omits topic, deliveries keep it. |
| `commit` | settle | Includes your block. Nothing to save means no count. |

Read `error.type` on failure. Success omits it.

| Value | Meaning |
|---|---|
| `not_committed` | Nothing stored |
| `unknown` | [Unconfirmed write](troubleshooting.md#the-result-is-unknown), excluded from sent count |
| `buffer_full` | Admission wait reached `maxBlock` |
| `messages_expired`, `data_loss` | [Reader decision required](consuming.md#handling-failures) |
| `timeout` | Statement cancelled (57014) |
| `permission_denied` | Missing grant (42501) |
| `database` | Other SQL error |
| `blocked` | Cleanup will retry a busy table or partition |
| `_OTHER` | Other failure such as application code |

### Cleanup operations

Sum across processes. Only one process reports at a time. Its overdue
gauge expires after five minutes.

| `jpgmq.cleanup.operation` | Action |
|---|---|
| `look` | Nothing due or another cleaner busy |
| `attempt` | Call failed before identifying work |
| `report` | Check overdue topics |
| `check` | Update schedule only |
| `turn`, `move` | Open segment or move partitions |
| `fold` | Compact records |
| `expire_markers`, `expire_age` | Remove delete markers or old values |
| `empty` | Empty oldest segment after any required folding |

From `check` down each names a topic and records a committed pass.
An `error.type` means the step inside it rolled back.

## Traces

| Span | Kind | When |
|---|---|---|
| `publish <topic>`, `publish_in_transaction <topic>` | PRODUCER | Per call, even if headers cannot fit. CLIENT if injection disabled or all records already carry context. |
| `send <topic>` | CLIENT | Per batch attempt, separate trace linked to callers |
| `poll <topic>` | CLIENT | Nonempty result, linked to origins |
| `commit <topic>` | CLIENT | Work to save |

Look for operation attributes and `messaging.batch.message_count` on
batches. Each span has at most 128 links. Multi-topic poll and commit
names omit topic. No per-message or cleanup spans.

With JDBC instrumentation look for `UPDATE jpgmq.heads` under publication.
One statement allocates offsets and inserts messages. Shared statements
belong to the first call. Each retains its span, count and headers.
Send and commit statements, including effects, also follow their spans.
Heartbeats and cleanup run outside request context.

Poll starts its span after finding messages, backdated by work time.
JDBC reads share the caller’s context. Even idle reads can start independent
traces. Reduce roots with `OTEL_TRACES_SAMPLER=parentbased_traceidratio`
and `OTEL_TRACES_SAMPLER_ARG=0.01`. Child spans follow parents.
`OTEL_INSTRUMENTATION_JDBC_ENABLED=false` disables JDBC spans process-wide.

### Processing a message

Use your tracer and configured propagator as in the
[tested handler](../src/integrationTest/kotlin/io/github/jocube/jpgmq/TelemetryTest.kt).

```kotlin
val origin = instance.propagators.textMapPropagator.extract(Context.root(), record.headers, HeaderGetter)
val span = tracer.spanBuilder("process ${record.topic.config.name}")
    .setSpanKind(SpanKind.CONSUMER).setParent(origin).startSpan()
```

Run the handler in `span.makeCurrent().use { … }` and end the span in
`finally`. Java uses `HeaderGetter.INSTANCE`. Parenting joins the publisher’s
trace. For replays or large batches use `addLink(Span.fromContext(origin).spanContext)`
to limit trace growth.

### What a trace header costs

Budget 75 bytes for one W3C `traceparent` (agent default) in an empty
header list. Shared traces compress better than distinct ones.
`tracestate` and baggage add bytes. **Topic readers can read baggage.**

Only sampled traces inject context through configured propagators.
`publish` uses its own span and `send` the caller’s current context.
Existing valid context stays and receives a link. New headers can be
omitted at message, call or buffer limits. `traceHeaders = false`
disables injection while preserving metrics, spans and links.

`record.headers` decodes once per record with independent arrays.
Recording polls read headers for links and skip consecutive copies.
`HeaderGetter.keys` preserves order and duplicates. Last value wins.

## The whole database

Run these queries centrally with the [read-only role](production.md#a-read-only-role).
A group without readers emits no lag metric. Cost grows with groups
and partitions, without reading messages.

```sql
-- How far is every group behind, and does anybody read?
SELECT group_name, topic, sum(distance) AS distance,
       count(*) FILTER (WHERE position < first_offset) AS lost_messages,
       count(*) FILTER (WHERE member_id IS NULL OR lease_until < now()) AS unread
FROM jpgmq.consumer_lag GROUP BY group_name, topic;

-- Does cleanup keep up?
SELECT topic, work, status, extract(epoch FROM now() - overdue_since) AS overdue_seconds,
       status = 'failing' AS failing
FROM jpgmq.cleanup;

-- What is stored? The rate of head is what was published, whoever did it.
SELECT topic, sum(head) AS head, sum(messages) AS messages
FROM jpgmq.partitions GROUP BY topic;
```

Alert when `lost_messages` exceeds zero or `unread` outlasts deployment.
Both count partitions. Also check forgotten markers during
[rebuilds](rebuilding.md). Investigate `distance` growing over an hour,
`overdue_seconds` above 300 or `failing`. [Find the cause](troubleshooting.md).
