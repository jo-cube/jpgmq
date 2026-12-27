# Guides

Start with [the first message and service loop](../README.md) or run
the [Kotlin and Java application](../examples/consumer/README.md).

- [When something is wrong](troubleshooting.md) covers lag, failed messages,
  uncertain commits, disk use, adding instances and upgrades.
- [Publish with SQL or in batches](publishing.md) · [Consume and replay](consuming.md) · [With Spring](spring.md)
- [Choose retention and rebuild state](rebuilding.md) · [Schedule cleanup](cleanup.md)
- [Inspect with SQL](looking-inside.md) · [Metrics and traces](observability.md)
- [Pools, timeouts, settings and grants](production.md)

## Testing an application

Run real PostgreSQL 18+ in a disposable database. Give each test fresh
topic and group names. Set `autoOffsetReset` to `EARLIEST` to include
records published before the first poll. `poll(Duration.ZERO)` waits
for one attempt, so you can check a committed message without sleeping.
Close the consumer to release the group. For unit tests, pass key and
value bytes to your handler.

For contributors see [development](development.md), [consumer protocol](internals/consuming.md)
and [storage](internals/storage.md).
