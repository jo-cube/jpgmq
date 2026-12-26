package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration.ZERO
import javax.sql.DataSource

internal class ConsumerIsolationTest : StorageFixture() {
    @ParameterizedTest @ValueSource(booleans = [false, true])
    fun `a leaked session level is named on join and on a later poll`(joined: Boolean) {
        val pool = object : DataSource by source {
            var leak = false
            override fun getConnection() = source.connection.apply {
                if (leak) transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
            }
        }
        consumer(pool).use { c ->
            if (joined) c.poll(ZERO)
            pool.leak = true
            val error = assertThrows(SQLException::class.java) { c.poll(ZERO) }
            pool.leak = false
            assertTrue("READ COMMITTED" in error.message!! && "REPEATABLE READ" in error.message!!, error.message)
            assertTrue(c.poll(ZERO).isEmpty())
        }
    }
}
