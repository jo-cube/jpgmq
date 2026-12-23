package io.github.jocube.jpgmq

import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit.SECONDS
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

internal fun CountDownLatch.pass() = check(await(10, SECONDS)) { "Gate timed out" }

internal open class Intercept(private val source: DataSource) : DataSource by source {
    val calls = AtomicInteger()
    open fun execute(connection: Connection, statement: PreparedStatement): ResultSet = statement.executeQuery()
    open fun release(connection: Connection) = connection.close()

    override fun getConnection(): Connection {
        val connection = source.connection
        return object : Connection by connection {
            override fun prepareStatement(sql: String): PreparedStatement {
                val statement = connection.prepareStatement(sql)
                return object : PreparedStatement by statement {
                    override fun executeQuery(): ResultSet {
                        calls.incrementAndGet()
                        return execute(connection, statement)
                    }
                }
            }
            override fun close() = release(connection)
        }
    }
}

internal class Gate(source: DataSource) : Intercept(source) {
    val entered = CountDownLatch(1)
    val proceed = CountDownLatch(1)
    lateinit var owner: Thread

    override fun execute(connection: Connection, statement: PreparedStatement): ResultSet {
        owner = Thread.currentThread()
        entered.countDown()
        proceed.pass()
        return statement.executeQuery()
    }
}
