# With Spring

Use the same `DataSource` for Spring JDBC and jpgmq. These results cover
Java 25, PostgreSQL 18, the JDBC and Actuator starters, Micrometer’s
OpenTelemetry tracing bridge and the enforced Boot dependency versions.

## Start the application

Call `Jpgmq.initialize(pool)` as the [schema owner](production.md#database-rights).
Both versions below initialized a fresh database and validated it again, including a schema installed with
jpgmq’s usual Flyway 13.12.1.

| Boot | Flyway core and PostgreSQL module | What happened before `initialize` |
|---|---|---|
| 3.5.16 | 11.7.2 | Boot created history in empty `public`. With an existing table and no history, startup failed. |
| 4.2.1 | 12.11.0 | These dependencies started no Flyway bean. Both databases opened. |

Set `spring.flyway.enabled=false` if Boot should leave application migrations
alone. Both applications started that way. jpgmq still ran its own migrations.

## Publish in a Spring transaction

Call a Spring bean through its transaction proxy.
Mark the method `@Transactional(rollbackFor = SQLException.class)`.
Write the order with `JdbcTemplate`. Get `db` from
`DataSourceUtils.getConnection(pool)` and call `publisher.publish(db, records)`.
In `finally` call `DataSourceUtils.releaseConnection(db, pool)`. Let failures
escape. Rolling back removed both order and message. A standalone `publish(record)`
would commit separately.

## Save results in a consumer transaction

Inside `reader.commit(batch, db -> …)` use
`new JdbcTemplate(new SingleConnectionDataSource(db, true))`.
The wrapper keeps the supplied connection open. The consumer owns the
transaction. Throwing rolled back the insert and the next poll returned the
same message. Close the consumer and publisher before closing the context.

## Collect metrics

Give an `SdkMeterProvider` bean a metric reader. On Boot 3 we passed the
injected `OpenTelemetry` bean to the publisher and consumer with
`o.setOpenTelemetry(api)`.
On Boot 4 these dependencies provided no such bean. We supplied
`OpenTelemetrySdk.builder().setMeterProvider(meters).build()` and passed that
instance. In both cases the SDK reader received [metrics](observability.md).
None appeared automatically in Micrometer’s registry.
