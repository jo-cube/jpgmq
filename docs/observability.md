# Observability

jpgmq reports spans and metrics to [OpenTelemetry](https://opentelemetry.io/docs/languages/java/).
It brings only the API. Without an instance nothing is measured. Telemetry
never sends SQL, never starts a thread and never changes a result. If the
instance fails, jpgmq goes on and logs that once per process.

These numbers describe what this process does. The state of the whole
database is in [views that you query](#the-whole-database).

## Switching it on

Every publisher, consumer and Maintenance takes the global instance that
exists **when it is created**, unless its settings name one.

- With the OpenTelemetry Java agent there is nothing to do.
- With the SDK, register it as global before you create the first handle, or
  pass it on.
- In a framework that builds the instance, such as Spring Boot or Quarkus,
  inject `OpenTelemetry` and pass it on. It is often not the global one.

```kotlin
val publisher = Publisher(dataSource, PublisherConfig { openTelemetry = instance })
val consumer = Consumer(dataSource, ConsumerConfig("billing") { openTelemetry = instance })
```

```java
var publisher = new Publisher(dataSource, new PublisherConfig(o -> o.setOpenTelemetry(instance)));
```

Pass the same object everywhere. To switch telemetry off for one handle, pass
`OpenTelemetry.noop()`. All handles on one DataSource share
[one cleaner](cleanup.md). It reports to the instance of the Maintenance that
runs it. If there is none or it has no instance, the oldest open handle with an
instance counts.

The instrumentation scope is `jpgmq` with the version of the library. Names
starting with `messaging.` follow the
[semantic conventions for messaging](https://opentelemetry.io/docs/specs/semconv/messaging/),
which are still in development, so they can change with a later version.

## Metrics

| Metric | Unit | Attributes | Meaning |
|---|---|---|---|
| `messaging.client.operation.duration` | s | operation, topic, group, error | How long a call took, as a histogram. |
| `messaging.client.sent.messages` | {message} | operation, topic | Messages known to be stored. |
| `messaging.client.consumed.messages` | {message} | operation, topic, group | Messages that `poll` returned, also repeated ones. |
| `jpgmq.consumer.last_poll` | s | topic, group | Time since the last poll attempt, including an attempt that is still blocked. |
| `jpgmq.consumer.lag` | {message} | topic, group | Offsets between the next message for the application and the head at the last read. |
| `jpgmq.consumer.partitions` | {partition} | topic, group | Partitions that the consumers of this process own. |
| `jpgmq.send.buffer.messages` | {message} | topic | Messages accepted by `send` and not finished yet. |
| `jpgmq.send.buffer.size` | By | topic | What they take from `bufferMemory`. |
| `jpgmq.send.buffer.duration` | s | topic | How long the oldest message of each batch waited before a sender took it, as a histogram. |
| `jpgmq.cleanup.duration` | s | cleanup operation, topic, error | How long each step of the cleaner took, with its connection, as a histogram. |
| `jpgmq.cleanup.messages` | {message} | cleanup operation, topic | Messages that were folded, expired or emptied. |
| `jpgmq.cleanup.overdue_topics` | {topic} | | Topics whose cleanup is overdue by five minutes or failed, as of the last report. |

The three `messaging.client` metrics carry `messaging.system.name=jpgmq`
and `messaging.operation.name`. Duration also has `messaging.operation.type`.
Topic and group mean `messaging.destination.name` and
`messaging.consumer.group.name`. The cleanup step is `jpgmq.cleanup.operation`.
All three histograms suggest upper bounds in seconds of 0.005, 0.01, 0.025,
0.05, 0.075, 0.1, 0.25, 0.5, 0.75, 1, 2.5, 5, 7.5 and 10.

Last poll, partitions, lag, buffer messages and bytes, and overdue topics are
gauges. For each topic and group, `last_poll` shows the **largest** elapsed
time in this process. It starts on the first attempt. Further attempts during
a long poll and deliveries from the local buffer restart the clock. At
`maxPollInterval` that handle stops contributing partitions and lag. Its
clock keeps running. Other gauge values add up across handles. All end at
`close`, even if it runs out of time.

| When this rises | Look at |
|---|---|
| `jpgmq.consumer.last_poll` approaching `maxPollInterval` | A stuck poll or slow processing. Check the pool, database waits and work between calls before partitions change hands. |
| Duration of `publish` or `send` | Locks and disk of the database, the pool, a slow commit on a standby. |
| Any `error.type` | The table below. |
| Lag | More consumers up to the number of partitions, a larger poll, or the work between polls. A gauge that stands still can mean that nobody polls. |
| Partitions above or below your expectation | Members that come and go, see [consuming](consuming.md). |
| Send buffer | The database is slower than the callers. With a full buffer `send` waits up to `maxBlock`. |
| Send buffer duration well above `linger` | Too few senders. Raise `maxInFlightRequests` if the pool has room. |
| Cleanup duration, `blocked` | A long transaction holds a table, see [looking inside](looking-inside.md#why-does-the-disk-fill). |
| Overdue topics | [What stops cleanup](cleanup.md#retention-and-monitoring). |

### Operations

| `messaging.operation.name` | `messaging.operation.type` | Time and count |
|---|---|---|
| `publish` | send | The whole call. After an interrupted wait, until the result is known. |
| `send` | send | One stored batch, from the moment a sender takes it. The wait before that is in `jpgmq.send.buffer.duration`. A call that never entered the buffer is a failed `send` of its own. |
| `publish_in_transaction` | send | `publish(connection, …)`. Only your transaction decides whether these messages are stored, so they are **never counted as sent**. The `head` in [`jpgmq.partitions`](#the-whole-database) includes them once you commit. |
| `poll` | receive | The work, **without the pauses** in which it waits for messages. It includes rebalancing and your rebalance listener. Every poll counts, also an empty one. |
| `commit` | settle | The whole call. `commit(batch) { … }` **contains your block**. A commit with nothing to save does not count. |

If one consumer reads several topics, one poll covers all of them. Then the
duration has no topic, but the consumed messages do.

`error.type` is absent after success and otherwise one of these:

| `error.type` | Meaning |
|---|---|
| `not_committed` | Nothing was stored or saved. |
| `unknown` | The reply was lost, so the messages may be stored. They are not counted as sent. See [publishing](publishing.md). |
| `buffer_full` | `send` waited `maxBlock` for space. |
| `messages_expired`, `data_loss` | The consumer [has to decide where to go on](consuming.md#handling-failures). |
| `timeout` | PostgreSQL cancelled a statement (57014). |
| `permission_denied` | A right is missing (42501). |
| `database` | Any other SQL error. |
| `blocked` | Cleanup found the table or partition in use and tries again. |
| `_OTHER` | Anything else, such as an exception from your effects block or listener. |

A wakeup, an interrupt and closing the consumer during a poll are not failures.
Messages that were still in the buffer when `close` ran out of time are not
counted. Their receipts carry the failure.

### Cleanup operations

| `jpgmq.cleanup.operation` | What happened |
|---|---|
| `look` | Nothing was due, or another cleaner was at work. |
| `attempt` | The call failed before it could say what it did. It has an `error.type`. |
| `check` | A topic was examined and only its schedule changed. |
| `turn`, `move` | A new segment was opened, or partitions moved on to it. |
| `fold` | Messages were compacted. |
| `expire_markers`, `expire_age` | Delete markers or old values of a compacted topic were removed. |
| `empty` | The oldest segment was emptied. For a compacted topic its messages had been folded before. |
| `report` | The periodic search for overdue topics. |

Everything except `look`, `attempt` and `report` is a committed pass and names
its topic. With an `error.type` the step itself was undone. All services of a
database share the work, so add up the cleanup metrics of all processes. Only
one process makes each report, and its gauge ends after five minutes.

Attributes are never keys, values, offsets, partitions, member ids or error
texts. The number of time series grows with topics times groups.

## Traces

| Span | Kind | When |
|---|---|---|
| `publish <topic>`, `publish_in_transaction <topic>` | PRODUCER | Once per call. Its context goes into the messages. CLIENT if it does not. |
| `send <topic>` | CLIENT | Once per stored batch, in a trace of its own with links to the callers. |
| `poll <topic>` | CLIENT | If messages came back, with links to where they came from. |
| `commit <topic>` | CLIENT | If there was something to save. |

There is no span per message and none for cleanup. Batches carry
`messaging.batch.message_count`. A span has at most 128 links. A poll or commit
that covers several topics has no topic in its name.

`publish` stores the context of its own span in the messages, `send` the
context that is current on the calling thread. They use the propagators of the
instance, by default W3C with the header `traceparent`. A message that already
carries a valid context keeps it, and the span links to it. With JDBC
instrumentation, statements for `publish`, `publish_in_transaction`, `send`
and `commit` run under the corresponding span, including the effects block.
The sender starts each batch in its own trace. Heartbeats and cleanup run
outside the request that created the handle.

A poll can return empty. jpgmq starts its span only when there are messages,
backdating it by the time spent working. JDBC reads therefore share the
caller's context with that span. Without a caller span each read can start
a trace of its own.

### What the Java agent adds

Spans use the same attributes as operation duration, plus the batch count
where applicable. Agent 2.33.1 also added `thread.name` and `thread.id`.
Look for the JDBC span **`UPDATE jpgmq.heads`** under a publish. The same
statement allocates offsets and inserts into the log.

With JDBC instrumentation on and every trace sampled, one idle minute with
one publisher, one consumer polling an empty partition, HikariCP and the
default intervals produced **241 JDBC spans in 241 traces**. We saw 123
poll queries, 102 spans on the reader thread with an empty statement,
3 heartbeats and 13 cleanup calls including one report. jpgmq emitted no
spans of its own during this minute. Counts depend on pool validation,
polling, scheduling and other users of the database.

For fewer idle traces, set `OTEL_TRACES_SAMPLER=parentbased_traceidratio`
and choose a fraction with `OTEL_TRACES_SAMPLER_ARG` (for example `0.01`).
This samples new roots, including other operations. It keeps the parent's
decision for child spans. If you want no JDBC spans anywhere in the process,
`OTEL_INSTRUMENTATION_JDBC_ENABLED=false` disables them, including the
statements under publishes and commits.

### Processing a message

Processing belongs to your application, so you start its span. The context of
the message is in its headers:

```kotlin
val origin = instance.propagators.textMapPropagator.extract(Context.root(), record.headers, HeaderGetter)
val span = tracer.spanBuilder("process ${record.topic.config.name}")
    .setSpanKind(SpanKind.CONSUMER).setParent(origin).startSpan()
try {
    span.makeCurrent().use { handle(record) }
} finally {
    span.end()
}
```

```java
var origin = instance.getPropagators().getTextMapPropagator()
    .extract(Context.root(), record.getHeaders(), HeaderGetter.INSTANCE);
```

With `setParent` the work appears in the trace of the publisher. For large
batches or a replay use `addLink(Span.fromContext(origin).spanContext)` instead,
so that old traces do not grow.

### What a trace header costs

Only sampled traces are stored, so your sampler decides how many messages have
one. A `traceparent` takes 75 bytes in the message. Compression removes most
of it if the messages of a call share a trace, as they do with `publish`. Bytes
per message with random values of 200 bytes:

| Messages per call | Write-ahead log | Table |
|---|---|---|
| 1 | 618, with header 709 | 556, with header 638 |
| 32, one trace | 255, with header 259 | 382, with header 386 |
| 500, one trace | 235, with header 235 | 240, with header 242 |
| 500, a trace for each | 235, with header 289 | 240, with header 296 |

Headers travel with the message. Reading `record.headers` decodes them once
per record. Each record has its own byte arrays. A recording poll span also
reads headers for links, skipping consecutive copies of the same text.
`HeaderGetter.keys` lists names in order, including duplicates. The last value
of a name wins. A local backlog of 200,000 messages with 256-byte values
and one shared trace per thousand messages read at 554–571 thousand
messages/s with headers and 601–616 thousand without, with no SDK. With
all traces sampled these rates were 548–563 and 607–612 thousand/s.

`tracestate` and baggage add their own length if your propagators use them.
Anyone who can read the topic can read baggage.

The header counts for `maxMessageBytes`, the 16 MiB of a call and
`bufferMemory` like any other. If a message only fits without it, the message
is stored without it. To store none at all:

```kotlin
PublisherConfig { traceHeaders = false }
```

Spans and metrics remain, and the span of a batch still links to its callers.

## The whole database

A process only knows its own work. A group without any consumer has no lag
metric, although it falls behind. Ask the database for that, from **one** place
and with the [read-only role](production.md#a-read-only-role). Most monitoring
systems can run a query and store the result.

```sql
-- How far is every group behind, and does anybody read?
SELECT group_id, topic, sum(distance) AS distance,
       count(*) FILTER (WHERE position < first_offset) AS lost_messages,
       count(*) FILTER (WHERE member_id IS NULL OR lease_until < now()) AS unread
FROM jpgmq.consumer_lag GROUP BY group_id, topic;

-- Does cleanup keep up?
SELECT topic, work, status, extract(epoch FROM now() - overdue_since) AS overdue_seconds,
       last_error IS NOT NULL AS failing
FROM jpgmq.cleanup;

-- What is stored? The rate of head is what was published, whoever did it.
SELECT topic, sum(head) AS head, sum(messages) AS messages
FROM jpgmq.partitions GROUP BY topic;
```

`lost_messages` and `unread` count partitions. Good first alerts are:

- `lost_messages` above zero. Messages expired before the group read them.
- `overdue_seconds` above 300, or `failing`. Tables grow until this is fixed.
- `distance` that keeps growing over an hour. The size alone says little.
- `unread` above zero for longer than a deployment takes.

The queries read only the small tables that describe topics and groups, never
messages. With 50 topics of 8 partitions and 4 groups they took 41, 12 and 12
pages in memory and 1.2, 0.3 and 0.2 ms. That grows with partitions times
groups, so once a minute is no burden.

[Looking inside](looking-inside.md) helps with the search for the cause.
