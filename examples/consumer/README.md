# An order through two processes

This standalone Gradle build needs Java 25, PostgreSQL 18+ and the published
library. HikariCP and SLF4J Simple are application choices. The JDBC driver
and Flyway come with jpgmq.

[Main.kt](src/main/kotlin/example/Main.kt) creates a topic with one partition
so all updates for the example order arrive in sequence. It publishes
`created` in the transaction that inserts the order and waits for a `send`
receipt for `paid`. [Dispatch.java](src/main/java/example/Dispatch.java)
publishes `shipped` and reads the history in its own audit group.

The billing group writes the first two states to a table in the transaction
that acknowledges them. It reads the shipment and exits without saving that
batch. `resume` must see exactly the shipment. Both processes check the table
through the application pool after closing the publisher and consumers.

Both processes [rebuild prices](../../docs/rebuilding.md) from an empty map
using the same group. Each assignment rewinds before delivery. `resume`
checks the original price, publishes a deletion, rebuilds again and checks
that the key disappeared. It also runs the [Kotlin quick start](src/main/kotlin/example/Hello.kt).
The [Java quick start](src/main/java/example/Hello.java) has its own `main`.

## Run

Use an **empty disposable database** owned by an ordinary login. Set
`JPGMQ_JDBC_URL`, `JPGMQ_DB_USER` and `JPGMQ_DB_PASSWORD`. In this directory,
with Gradle 9.7.1 and a published version, run these commands.

```sh
gradle run -PjpgmqVersion=0.1.0-alpha.2 --args=seed
gradle run -PjpgmqVersion=0.1.0-alpha.2 --args=resume
```

For a local snapshot, run
`./gradlew publishToMavenLocal -Dmaven.repo.local="$PWD/build/local-maven"`
at the checkout root. Back in this directory, replace the version option with `-PjpgmqRepository="$PWD/../../build/local-maven"`. The example
uses the packaged library. `just verify` tests both Gradle metadata and the POM.

## Keep a service running

See [Kotlin](src/main/kotlin/example/Forward.kt) or
[Java](src/main/java/example/Forward.java) for a worker that forwards UTF-8
order IDs to an invoice topic. Supply an unsubscribed consumer, a publisher,
the two topics and an `AtomicBoolean`. Set the flag and call `reader.wakeup()`
to stop. Wait for the worker, then close the consumer and publisher. These functions are
separate from the two finite commands above.

Both files also show [how to set a bad order aside](../../docs/troubleshooting.md#a-message-always-fails).
During `resume`, [CheckOrders.kt](src/main/kotlin/example/CheckOrders.kt)
runs each `processOrders` with three orders. The middle one violates a
CHECK constraint. On first delivery and on replay with a fresh group, the check expects both good orders exactly once, one
rejected row and a saved position of three. A failed retry leaves the row
in place. After correcting the value the same handler accepts it once,
even if two retries run in succession.
