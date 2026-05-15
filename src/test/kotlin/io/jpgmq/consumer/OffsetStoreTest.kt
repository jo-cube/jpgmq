package io.jpgmq.consumer

import io.jpgmq.connection.ConnectionManager
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet

class OffsetStoreTest {

    private lateinit var connectionManager: ConnectionManager
    private lateinit var connection: Connection
    private lateinit var offsetStore: OffsetStore

    @BeforeEach
    fun setup() {
        connectionManager = mockk()
        connection = mockk(relaxed = true)
        offsetStore = OffsetStore(connectionManager)

        // Default: withPooledConnection runs the block with our mock connection
        every { connectionManager.withPooledConnection<Any>(any()) } answers {
            val block = firstArg<(Connection) -> Any>()
            block(connection)
        }
    }

    @Test
    fun `getCommitted returns committed offset value`() {
        val stmt = mockk<PreparedStatement>(relaxed = true)
        val rs = mockk<ResultSet>(relaxed = true)

        every { connection.prepareStatement(any()) } returns stmt
        every { stmt.executeQuery() } returns rs
        every { rs.next() } returns true
        every { rs.getLong(1) } returns 42L

        val result = offsetStore.getCommitted("group1", "my_topic", 0)
        assertEquals(42L, result)

        verify { stmt.setString(1, "group1") }
        verify { stmt.setString(2, "my_topic") }
        verify { stmt.setInt(3, 0) }
    }

    @Test
    fun `getCommitted throws when no row exists`() {
        val stmt = mockk<PreparedStatement>(relaxed = true)
        val rs = mockk<ResultSet>(relaxed = true)

        every { connection.prepareStatement(any()) } returns stmt
        every { stmt.executeQuery() } returns rs
        every { rs.next() } returns false

        val ex = assertThrows<IllegalStateException> {
            offsetStore.getCommitted("group1", "my_topic", 0)
        }
        assertTrue(ex.message!!.contains("No offset row"))
        assertTrue(ex.message!!.contains("group=group1"))
    }

    @Test
    fun `commit executes UPDATE with monotonic guard`() {
        val stmt = mockk<PreparedStatement>(relaxed = true)
        every { connection.prepareStatement(any()) } returns stmt
        every { stmt.executeUpdate() } returns 1

        offsetStore.commit("group1", "my_topic", 2, 50L)

        verify { stmt.setLong(1, 50L) }       // SET committed_offset = ?
        verify { stmt.setString(2, "group1") } // WHERE group_id = ?
        verify { stmt.setString(3, "my_topic") } // AND topic_name = ?
        verify { stmt.setInt(4, 2) }           // AND partition_num = ?
        verify { stmt.setLong(5, 50L) }        // AND committed_offset < ?
        verify { stmt.executeUpdate() }
    }

    @Test
    fun `commit with lower offset is a no-op at SQL level`() {
        // The monotonic guard (WHERE committed_offset < ?) means
        // committing a lower offset results in 0 rows updated — no error
        val stmt = mockk<PreparedStatement>(relaxed = true)
        every { connection.prepareStatement(any()) } returns stmt
        every { stmt.executeUpdate() } returns 0 // 0 rows affected — lower offset

        // Should not throw
        offsetStore.commit("group1", "my_topic", 0, 5L)
        verify { stmt.executeUpdate() }
    }

    @Test
    fun `commitAll executes batch UPDATE in single transaction`() {
        val stmt = mockk<PreparedStatement>(relaxed = true)
        every { connection.prepareStatement(any()) } returns stmt
        every { connection.autoCommit } returns true
        every { stmt.executeBatch() } returns intArrayOf(1, 1)

        val offsets = mapOf(0 to 10L, 1 to 20L)
        offsetStore.commitAll("group1", "my_topic", offsets)

        verify { connection.autoCommit = false }
        verify(exactly = 2) { stmt.addBatch() }
        verify { stmt.executeBatch() }
        verify { connection.commit() }
        verify { connection.autoCommit = true }
    }

    @Test
    fun `commitAll with empty offsets is a no-op`() {
        offsetStore.commitAll("group1", "my_topic", emptyMap())

        // Should not even acquire a connection
        verify(exactly = 0) { connection.prepareStatement(any()) }
    }

    @Test
    fun `commitAll rolls back on exception`() {
        val stmt = mockk<PreparedStatement>(relaxed = true)
        every { connection.prepareStatement(any()) } returns stmt
        every { connection.autoCommit } returns true
        every { stmt.executeBatch() } throws RuntimeException("DB error")

        assertThrows<RuntimeException> {
            offsetStore.commitAll("group1", "my_topic", mapOf(0 to 10L))
        }

        verify { connection.rollback() }
        verify { connection.autoCommit = true }
    }
}
