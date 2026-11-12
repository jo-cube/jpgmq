# Observability

jpgmq uses the stable OpenTelemetry Java API 1.68.0 and instrumentation scope
`jpgmq`. Configure the application's global Java agent or SDK **before constructing
publishers/consumers or calling `Jpgmq.start`**. The library installs no SDK,
exporter, periodic metric reader, telemetry thread, or shutdown hook. It neither
closes the application's providers nor configures global propagation or sampling.
SLF4J remains the logging API, without a bundled binding.

With no registered global provider, operation instrumentation takes a short inactive
path and does not register a no-op global instance. A valid manually supplied
OpenTelemetry context can still be propagated. Runtime exceptions from telemetry
providers are isolated from messaging operations and logged once. Providers should
remain prompt: a blocking provider can delay the calling operation, and fatal JVM
failures cannot be isolated. Exporter and SDK resource management belong to the app.

## Tracing and headers

There is one send span per publishing transaction, one receive span per public
`poll`, and one settle span per public `commit`; no per-record spans. Spans cover
JDBC completion and connection cleanup. Receive/settle spans use `CLIENT`, send
spans use `PRODUCER`. No span or context scope spans application processing.
The application can create its own processing span around its poll/process/commit
loop; the receive child carries links to the originating message contexts.

Propagation uses the API's W3C Trace Context propagator, not baggage or arbitrary
configured propagators. UTF-8 application headers are not required: their binary
contents, repeated names, and order remain intact. jpgmq appends ASCII
`jpgmq.otel.traceparent` and, where available, `jpgmq.otel.tracestate` headers.
The last matching namespaced entry is authoritative. A preexisting valid
namespaced creation context is preserved; standard unprefixed application headers
are untouched and are not interpreted as jpgmq propagation metadata. Input records
and their header lists are never mutated by instrumentation.

Synchronous records without custom metadata use the send span's context. Async
submissions capture their ambient creation context **before capacity waiting**;
distinct submissions keep distinct origins when combined into one transaction.
Their send span is a new batch root linked to those origins. A contextless async
record instead uses that batch's context, with traceparent only. Its fixed 84-byte
encoded-header overhead is reserved during admission when a provider is registered
at publisher construction; a no-op provider can leave that reservation unused.
Injected metadata counts toward byte limits. Larger trace state on an ambient
submission is sized exactly before admission. Borrowed-payload lifetime is unchanged.
The application/agent remains responsible for context propagation across its own
coroutine suspensions; do not hold a thread-local `makeCurrent()` scope across a
suspending application operation. jpgmq's trace scopes enclose only synchronous work.

Receive spans link to extracted origins without adopting an arbitrary record as
the batch parent. Send spans link to custom origins. Links are deduplicated and
bounded to 128 distinct contexts per span (the SDK may impose a lower limit);
headers for every record are still retained. Links are added after span creation,
so they do not drive head sampling. Unrecorded spans skip link extraction and link
allocation; unsampled contexts still propagate. Compaction and replay retain these
headers as ordinary record metadata.

Span attributes include `messaging.system.name=jpgmq`, operation name/type, batch
count, and relevant topic/group names. Keys, values, individual offsets, member
identities, and exception messages/stacks are not recorded. The implementation uses
the current [messaging conventions](https://opentelemetry.io/docs/specs/semconv/messaging/messaging-spans/),
which remain under development; attribute strings are local constants rather than
an additional incubating conventions dependency.

## Metrics

All metric attributes have bounded cardinality: system, fixed operation name/type,
and a fixed `error.type` on failures. **No topic, group, member, key, or offset labels.**

| Instrument | Meaning |
| --- | --- |
| `messaging.client.operation.duration` | Publish, poll, and commit call duration, seconds |
| `messaging.client.sent.messages` | Acknowledged committed records, including cleanup-error results; unknown outcomes excluded |
| `messaging.client.consumed.messages` | Records returned by successful polls, including replay |
| `jpgmq.batch.records`, `jpgmq.batch.bytes` | Operation batch size and existing encoded byte count |
| `jpgmq.operation.duration`, `jpgmq.operation.errors` | Coordination/storage duration and failed operation count |
| `jpgmq.producer.batch.records`, `.batch.bytes`, `.queue.duration` | Async batch occupancy, reserved bytes, and oldest-record queue wait |
| `jpgmq.producer.unattempted.messages` | Accepted async records rejected without attempting JDBC after stop/failure |
| `jpgmq.group.assigned_partitions`, `.assignment_changes` | Assigned count and ownership transfers computed during rebalance |
| `jpgmq.maintenance.pending_topics` | Needed topics in each bounded discovery page, not a global backlog gauge |
| `jpgmq.maintenance.work` | Applied keys, reclaimed windows, or expired tombstones, distinguished by operation |
| `jpgmq.maintenance.failures` | Failures reported by the embedded scheduler |

Byte metrics reuse encoded headers during publishing and the reader's existing
byte count during polling. They require no SQL, payload copying, or header
re-encoding. Compaction measurements include preparation and atomic publication;
reclamation includes detach/finalize/drop. Provisioning and activation spans cover
automatic maintenance transactions. Group join/reconcile/leave spans include lock
waits; rebalance metrics describe staged assignments and can precede caller rollback.
They are operational measurements, not an audit log. Repeated commits measure calls,
not newly processed records. A zero-record bootstrap completion remains observable.

Error categories are `publication_{not_committed,unknown,committed}`,
`commit_{not_committed,unknown,committed}`, `ownership_lost`, `retention_gap`,
`deletion_history_gap`, `bootstrap_expired`, `cancelled`, `database`,
`invalid_operation`, and `internal`. Error spans set status and category only;
the original application exception and transaction outcome are preserved.

Duration histograms supply second-based bucket advice resolving 5-ms operations,
rather than the SDK's unit-independent defaults starting at five seconds. An
application's SDK Views can override that advice. The [real-agent check](../benchmarks/resilience.md)
verifies exported spans, links, coroutine contexts, metric attributes, and buckets.

## API boundaries

The public lifecycle remains unchanged: `initialize` only migrates, while `start`
returns a closeable maintenance handle. Both borrow connections and leave the
DataSource caller-owned. Sync publishing owns its short transaction; async publishing
borrows buffers through receipt completion and owns bounded worker jobs. Caller
scopes parent only library jobs. `Consumer` permits one outstanding batch, explicit
fenced commits, and no automatic application progress.

Bootstrap remains an explicit rebuild from empty state; resume confirms surviving
materialized state, renewal extends only valid protection, and reset requires
inactive selected partitions. Telemetry grants no recovery authority. Unknown
commit outcomes still require application-directed inspection and recovery.

One error inconsistency was corrected: runtime connection-pool rejection before a
synchronous transaction now reports `PublicationException(NOT_COMMITTED)`, SQLSTATE
`08001`, matching async behavior and retaining the original pool cause. Input
validation remains separate. No public method signatures were changed.

See [focused PostgreSQL overhead measurements](../benchmarks/telemetry.md) and the
[Java API contract](https://opentelemetry.io/docs/languages/java/api/).
