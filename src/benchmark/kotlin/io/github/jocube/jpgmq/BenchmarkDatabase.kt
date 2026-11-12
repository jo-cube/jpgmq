package io.github.jocube.jpgmq

import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID

// Administrative credentials create fixtures only; measured library work uses an ordinary owner.
internal class BenchmarkDatabase : AutoCloseable {
    private val name = "jpgmq_bench_${UUID.randomUUID().toString().replace("-", "")}"
    private val admin = source("postgres", "postgres")
    val source: PGSimpleDataSource = source(name, name)

    init {
        admin.connection.use { connection -> connection.createStatement().use { statement ->
            statement.execute("CREATE ROLE $name LOGIN PASSWORD 'jpgmq-test'")
            try { statement.execute("CREATE DATABASE $name OWNER $name TEMPLATE template0") }
            catch (failure: Throwable) {
                try { statement.execute("DROP ROLE $name") } catch (cleanup: Throwable) { failure.addSuppressed(cleanup) }
                throw failure
            }
        } }
    }

    override fun close() {
        admin.connection.use { connection -> connection.createStatement().use { statement ->
            // Keep the role if dropping its database fails, so cleanup can be retried explicitly.
            statement.execute("DROP DATABASE $name WITH (FORCE)")
            statement.execute("DROP ROLE $name")
        } }
    }

    private fun source(database: String, userName: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1"))
        setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt() ?: 55432))
        databaseName = database
        user = userName
        password = "jpgmq-test"
        connectTimeout = 5
        socketTimeout = 30
    }
}
