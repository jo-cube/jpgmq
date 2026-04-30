package io.jpgmq.connection

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import org.postgresql.ds.PGSimpleDataSource

@Tag("integration")
class ConnectionManagerIntegrationTest {

    private lateinit var dataSource: PGSimpleDataSource
    private var manager: ConnectionManager? = null

    @BeforeEach
    fun setUp() {
        dataSource = PGSimpleDataSource().apply {
            serverNames = arrayOf("localhost")
            portNumbers = intArrayOf(5433)
            databaseName = "jpgmq_test"
            user = "jpgmq"
            password = "jpgmq"
        }
    }

    @AfterEach
    fun tearDown() {
        manager?.close()
    }

    @Test
    fun `pooled connection executes query and is returned`() {
        manager = ConnectionManager(dataSource)

        val result = manager!!.withPooledConnection { conn ->
            conn.createStatement().use { stmt ->
                stmt.executeQuery("SELECT 1 AS val").use { rs ->
                    rs.next()
                    rs.getInt("val")
                }
            }
        }

        assertEquals(1, result)
    }

    @Test
    fun `pinned connection stays open across multiple operations`() {
        manager = ConnectionManager(dataSource)
        val pinned = manager!!.acquirePinnedConnection()

        // First operation
        pinned.createStatement().use { stmt ->
            stmt.executeQuery("SELECT 1").use { rs -> rs.next() }
        }

        // Connection still open
        assertFalse(pinned.isClosed)

        // Second operation
        pinned.createStatement().use { stmt ->
            stmt.executeQuery("SELECT 2").use { rs -> rs.next() }
        }

        assertFalse(pinned.isClosed)
    }

    @Test
    fun `close invalidates all pinned connections`() {
        manager = ConnectionManager(dataSource)
        val pinned1 = manager!!.acquirePinnedConnection()
        val pinned2 = manager!!.acquirePinnedConnection()

        assertFalse(pinned1.isClosed)
        assertFalse(pinned2.isClosed)

        manager!!.close()
        manager = null // prevent double-close in tearDown

        assertTrue(pinned1.isClosed)
        assertTrue(pinned2.isClosed)
    }

    @Test
    fun `applyMigrations creates metadata tables`() {
        manager = ConnectionManager(dataSource)
        manager!!.applyMigrations()

        val tables = manager!!.withPooledConnection { conn ->
            conn.createStatement().use { stmt ->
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
        }

        assertTrue(tables.contains("pgmq_topics"))
        assertTrue(tables.contains("pgmq_consumer_groups"))
        assertTrue(tables.contains("pgmq_group_members"))
        assertTrue(tables.contains("pgmq_partition_assignments"))
        assertTrue(tables.contains("pgmq_offsets"))
        assertTrue(tables.contains("pgmq_inflight_offsets"))
    }

    @Test
    fun `methods throw after close`() {
        manager = ConnectionManager(dataSource)
        manager!!.close()

        assertThrows<IllegalStateException> {
            manager!!.withPooledConnection { it }
        }
        assertThrows<IllegalStateException> {
            manager!!.acquirePinnedConnection()
        }
        assertThrows<IllegalStateException> {
            manager!!.applyMigrations()
        }
        manager = null
    }
}
