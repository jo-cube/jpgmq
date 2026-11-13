# Documentation

Start with the [README](../README.md) and the [standalone application](../examples/consumer/README.md).
The application owns its pool, processing and external state; jpgmq owns only its
borrowed connections and explicitly started lifecycle jobs.

## Application guides

| Guide | Purpose |
| --- | --- |
| [Publishing](publishing.md) | Topic configuration, routing, binary ownership, synchronous and asynchronous batches |
| [Consuming](consuming.md) | Group lifecycle, bounded polls, manual acknowledgements, fencing and explicit reset |
| [Bootstrap](bootstrap.md) | Empty-state reconstruction, completion, renewal and crash recovery |
| [Observability](observability.md) | Application-owned OpenTelemetry and SLF4J integration |

## Maintainer guides

| Guide | Purpose |
| --- | --- |
| [Architecture](internals/architecture.md) | Schema ownership, transactional offsets, reads and group authority |
| [Storage](internals/storage.md) | Compaction publication, replay validity, bootstrap protection and physical recovery |
| [Maintenance](internals/maintenance.md) | Embedded scheduling, leases, fencing, cancellation and metadata lifecycle |
| [Development](development.md) | Build, tests, contribution expectations, artifacts and release prerequisites |
| [Performance](../benchmarks/README.md) | Bounded workloads, representative evidence and interpretation |

Public behavior belongs in the application guides and focused tests. Keep SQL
synchronization and recovery reasoning in the maintainer guides, linking shared
invariants rather than duplicating them across documents.
