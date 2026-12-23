package io.github.jocube.jpgmq

import org.flywaydb.core.Flyway
import javax.sql.DataSource

public object Jpgmq {
    /** Initializes jpgmq using borrowed connections; the caller retains ownership of [dataSource]. */
    public fun initialize(dataSource: DataSource) {
        dataSource.connection.useBorrowed { connection ->
            val product = connection.metaData.databaseProductName
            check(product == "PostgreSQL") {
                "jpgmq requires PostgreSQL 18 or newer; connected to $product."
            }
            connection.createStatement().use { statement ->
                statement.executeQuery("SHOW server_version_num").use { result ->
                    check(result.next()) { "PostgreSQL did not return server_version_num." }
                    val version = result.getInt(1)
                    check(version >= 180000) {
                        "jpgmq requires PostgreSQL 18 or newer; connected to PostgreSQL " +
                            "${connection.metaData.databaseProductVersion} (server_version_num=$version)."
                    }
                }
            }
        }

        Flyway.configure(Jpgmq::class.java.classLoader)
            .dataSource(dataSource)
            .defaultSchema("jpgmq")
            .schemas("jpgmq")
            .locations("classpath:jpgmq/db/migration")
            .validateMigrationNaming(true)
            .failOnMissingLocations(true)
            .load()
            .migrate()
    }
}
