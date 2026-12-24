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
through the application pool after closing all handles.

Both processes [rebuild prices](../../docs/rebuilding.md) from an empty map
using the same group. Each assignment rewinds before delivery. `resume`
checks the original price, publishes a deletion, rebuilds again and checks
that the key disappeared. It also runs the [quick start](src/main/kotlin/example/Hello.kt).

## Run

Use an **empty disposable database** owned by an ordinary login. Set
`JPGMQ_JDBC_URL`, `JPGMQ_DB_USER` and `JPGMQ_DB_PASSWORD`. In this directory,
with Gradle 9.7.1 and a published version, run these commands.

```sh
gradle run -PjpgmqVersion=0.1.0-alpha.1 --args=seed
gradle run -PjpgmqVersion=0.1.0-alpha.1 --args=resume
```

Before release, `just verify` at the library root provides the disposable
database and a local snapshot. It passes `-PjpgmqRepository` pointing to
the local Maven repository and runs this build twice, first with Gradle
module metadata and then with `-PpomOnly`. No library source or project
dependency is on the example's classpath.
