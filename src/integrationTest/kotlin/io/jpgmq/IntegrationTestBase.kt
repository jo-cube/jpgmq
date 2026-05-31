package io.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.postgresql.ds.PGSimpleDataSource
import java.util.UUID

/**
 * Shared setup for integration tests that use a single JpgmqClient.
 *
 * Provides:
 *   - [dataSource] configured for the local Docker Postgres on port 5433
 *   - [client] built from that dataSource (Flyway migrations applied)
 *   - [uniqueTopic] / [uniqueGroup] helpers generating UUID-based names
 *   - Automatic [client.close()] in tearDown
 *
 * Tests that need multiple clients or custom lifecycle (e.g. ConcurrencyIntegrationTest)
 * should NOT extend this class.
 */
@Tag("integration")
abstract class IntegrationTestBase {

    protected lateinit var dataSource: PGSimpleDataSource
    protected lateinit var client: JpgmqClient

    @BeforeEach
    fun setUpBase() {
        dataSource = PGSimpleDataSource().apply {
            serverNames = arrayOf("localhost")
            portNumbers = intArrayOf(5433)
            databaseName = "jpgmq_test"
            user = "jpgmq"
            password = "jpgmq"
        }
        client = JpgmqClient.Builder().dataSource(dataSource).build()
    }

    @AfterEach
    fun tearDownBase() {
        client.close()
    }

    protected fun uniqueTopic() = "test_${UUID.randomUUID().toString().replace("-", "").take(12)}"
    protected fun uniqueGroup() = "group_${UUID.randomUUID().toString().replace("-", "").take(12)}"
}
