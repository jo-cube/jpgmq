package io.jpgmq

import com.zaxxer.hikari.HikariDataSource
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.postgresql.ds.PGSimpleDataSource

@Tag("integration")
class JpgmqClientIntegrationTest {

    private var client: JpgmqClient? = null

    private fun createDataSource(): PGSimpleDataSource = PGSimpleDataSource().apply {
        serverNames = arrayOf("localhost")
        portNumbers = intArrayOf(5433)
        databaseName = "jpgmq_test"
        user = "jpgmq"
        password = "jpgmq"
    }

    @AfterEach
    fun tearDown() {
        client?.close()
    }

    @Test
    fun `build applies migrations and all pgmq tables exist`() {
        val ds = createDataSource()
        client = JpgmqClient.Builder()
            .dataSource(ds)
            .build()

        // Verify tables exist by querying metadata
        ds.connection.use { conn ->
            val tables = conn.createStatement().use { stmt ->
                stmt.executeQuery(
                    """
                    SELECT table_name FROM information_schema.tables 
                    WHERE table_schema = 'public' AND table_name LIKE 'pgmq_%'
                    ORDER BY table_name
                    """.trimIndent()
                ).use { rs ->
                    val names = mutableListOf<String>()
                    while (rs.next()) names.add(rs.getString("table_name"))
                    names
                }
            }

            assertTrue(tables.contains("pgmq_topics"))
            assertTrue(tables.contains("pgmq_consumer_groups"))
            assertTrue(tables.contains("pgmq_group_members"))
            assertTrue(tables.contains("pgmq_partition_assignments"))
            assertTrue(tables.contains("pgmq_offsets"))
            assertTrue(tables.contains("pgmq_inflight_offsets"))
        }
    }

    @Test
    fun `second build is idempotent`() {
        val ds = createDataSource()
        client = JpgmqClient.Builder().dataSource(ds).build()
        client!!.close()

        // Second build should not throw
        client = JpgmqClient.Builder().dataSource(ds).build()
        assertNotNull(client!!.admin)
    }

    @Test
    fun `builder without DataSource throws IllegalStateException`() {
        val ex = assertThrows<IllegalStateException> {
            JpgmqClient.Builder().build()
        }
        assertTrue(ex.message!!.contains("DataSource must be configured"))
    }

    @Test
    fun `passing HikariDataSource throws IllegalArgumentException`() {
        val rawDs = createDataSource()
        val hikariDs = HikariDataSource().apply {
            dataSource = rawDs
            maximumPoolSize = 2
        }

        try {
            val ex = assertThrows<IllegalArgumentException> {
                JpgmqClient.Builder().dataSource(hikariDs).build()
            }
            assertTrue(ex.message!!.contains("raw (unpooled) DataSource"))
        } finally {
            hikariDs.close()
        }
    }

    @Test
    fun `close releases resources`() {
        val ds = createDataSource()
        client = JpgmqClient.Builder().dataSource(ds).build()
        client!!.close()
        client = null
        // No exception means success — resources released
    }
}
