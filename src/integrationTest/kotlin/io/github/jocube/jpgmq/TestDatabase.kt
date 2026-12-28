package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.util.UUID
import java.util.concurrent.ConcurrentLinkedQueue
import javax.sql.DataSource

internal class TestDatabase(
    oldServer: Boolean = false,
    win1252: Boolean = false,
    encoding: String? = if (win1252) "WIN1252" else null,
) : AutoCloseable {
    val name = "jpgmq_test_${UUID.randomUUID().toString().replace("-", "")}"
    val port = System.getenv(if (oldServer) "JPGMQ_TEST_OLD_PORT" else "JPGMQ_TEST_PORT")
        ?.toInt() ?: if (oldServer) 55433 else 55432
    private val sources = mutableListOf<BorrowedDataSource>()
    private val admin = source("postgres", "postgres", "jpgmq-test")

    init {
        admin.connection.use { connection ->
            connection.createStatement().use { statement ->
                statement.execute("CREATE ROLE $name LOGIN PASSWORD 'jpgmq-test'")
                try {
                    val clause = if (encoding != null) " ENCODING '$encoding' LOCALE 'C'" else ""
                    statement.execute("CREATE DATABASE $name OWNER $name TEMPLATE template0$clause")
                } catch (failure: Exception) {
                    statement.execute("DROP ROLE $name")
                    throw failure
                }
            }
        }
    }

    fun proxied(proxyPort: Int): DataSource = source(name, name, "jpgmq-test").apply {
        setPortNumbers(intArrayOf(proxyPort))
        applicationName = "mixed"
        socketTimeout = 2
    }

    fun dataSource(password: String = "jpgmq-test"): BorrowedDataSource =
        BorrowedDataSource(source(name, name, password)).also(sources::add)

    fun execute(sql: String) {
        source(name, name, "jpgmq-test").connection.use { connection ->
            connection.createStatement().use { it.execute(sql) }
        }
    }

    fun executeAsAdmin(sql: String) {
        source(name, "postgres", "jpgmq-test").connection.use { connection ->
            connection.createStatement().use { it.execute(sql) }
        }
    }

    fun query(sql: String): List<String> = source(name, name, "jpgmq-test").connection.use { connection ->
        connection.createStatement().use { statement ->
            statement.executeQuery(sql).use { result ->
                buildList {
                    while (result.next()) add(result.getString(1))
                }
            }
        }
    }

    override fun close() {
        admin.connection.use { c ->
            try {
                val count = c.strings("SELECT deadlocks FROM pg_stat_database WHERE datname='$name'").single()
                assertEquals("0", count, "PostgreSQL deadlocks in $name")
                sources.forEach { it.assertReleased() }
            } finally {
                c.createStatement().use { statement ->
                    try {
                        statement.execute("DROP DATABASE $name WITH (FORCE)")
                    } finally {
                        statement.execute("DROP ROLE $name")
                    }
                }
            }
        }
    }

    private fun source(database: String, username: String, password: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1"))
        setPortNumbers(intArrayOf(port))
        databaseName = database
        user = username
        this.password = password
        connectTimeout = 5
        socketTimeout = 30
        applicationName = "jpgmq-integration-test"
    }
}

internal class BorrowedDataSource(private val delegate: DataSource) : DataSource by delegate, AutoCloseable {
    private val connections = ConcurrentLinkedQueue<Connection>()
    private var closed = false

    override fun getConnection(): Connection = delegate.connection.also(connections::add)

    override fun getConnection(username: String, password: String): Connection =
        delegate.getConnection(username, password).also(connections::add)

    override fun close() {
        closed = true
    }

    fun assertReleased() {
        assertFalse(closed, "Caller-owned DataSource was closed")
        assertTrue(connections.all { it.isClosed }, "Borrowed connections were not closed")
    }
}
