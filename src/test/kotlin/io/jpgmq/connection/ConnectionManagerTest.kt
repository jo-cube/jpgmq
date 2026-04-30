package io.jpgmq.connection

import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.sql.Connection
import java.sql.DatabaseMetaData
import javax.sql.DataSource

class ConnectionManagerTest {

    private fun mockDataSource(): DataSource {
        val metadata = mockk<DatabaseMetaData>(relaxed = true)
        val conn = mockk<Connection>(relaxed = true)
        every { conn.metaData } returns metadata
        every { conn.isValid(any()) } returns true
        every { conn.isClosed } returns false

        val ds = mockk<DataSource>(relaxed = true)
        every { ds.connection } returns conn
        return ds
    }

    @Test
    fun `closed state throws IllegalStateException on withPooledConnection`() {
        val ds = mockDataSource()
        val manager = ConnectionManager(ds)
        manager.close()

        assertThrows<IllegalStateException> {
            manager.withPooledConnection { it }
        }
    }

    @Test
    fun `closed state throws IllegalStateException on acquirePinnedConnection`() {
        val ds = mockDataSource()
        val manager = ConnectionManager(ds)
        manager.close()

        assertThrows<IllegalStateException> {
            manager.acquirePinnedConnection()
        }
    }

    @Test
    fun `closed state throws IllegalStateException on applyMigrations`() {
        val ds = mockDataSource()
        val manager = ConnectionManager(ds)
        manager.close()

        assertThrows<IllegalStateException> {
            manager.applyMigrations()
        }
    }

    @Test
    fun `acquirePinnedConnection sets autoCommit true`() {
        val conn = mockk<Connection>(relaxed = true)
        every { conn.isValid(any()) } returns true
        every { conn.isClosed } returns false

        val ds = mockk<DataSource>(relaxed = true)
        every { ds.connection } returns conn

        val manager = ConnectionManager(ds)
        val pinned = manager.acquirePinnedConnection()

        verify { conn.autoCommit = true }
        assertSame(conn, pinned)
        manager.close()
    }

    @Test
    fun `close is idempotent`() {
        val ds = mockDataSource()
        val manager = ConnectionManager(ds)
        manager.close()
        // Second close should not throw
        assertDoesNotThrow { manager.close() }
    }
}
