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
    open fun result(rows: ResultSet): ResultSet = rows
    open fun release(connection: Connection) = connection.close()

    override fun getConnection(): Connection {
        val connection = source.connection
        return object : Connection by connection {
            override fun prepareStatement(sql: String): PreparedStatement {
                val statement = connection.prepareStatement(sql)
                return object : PreparedStatement by statement {
                    // Run the same before/after hooks on the poll's two-result execution.
                    override fun execute(): Boolean {
                        if ("WITH me AS" !in sql) return statement.execute()
                        calls.incrementAndGet()
                        execute(connection, object : PreparedStatement by statement {
                            override fun executeQuery(): ResultSet {
                                check(statement.execute())
                                return statement.resultSet
                            }
                            override fun toString() = statement.toString()
                        })
                        return true
                    }
                    override fun getResultSet(): ResultSet = result(statement.resultSet)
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

// Consumer uses the real poll interval and lease. Advance only Consumption's
// handover clock, on the worker after SQL and before it processes the reply.
internal class HandoverClock {
    private var now = 0L

    fun install(consumer: Consumer) {
        val state = Consumer::class.java.getDeclaredField("subscription").apply { isAccessible = true }.get(consumer)
        val clock: () -> Long = { now }
        Consumption::class.java.getDeclaredField("clock").apply { isAccessible = true }.set(state, clock)
    }

    fun expireOnRead(source: DataSource, config: ConsumerConfig): DataSource = object : Intercept(source) {
        override fun execute(connection: Connection, statement: PreparedStatement): ResultSet =
            statement.executeQuery().also { now += config.maxPollInterval.toNanos() }
    }
}

internal fun DataSource.beforeCommit(gate: (Connection) -> Unit): DataSource = object : DataSource by this {
    override fun getConnection(): Connection {
        val raw = this@beforeCommit.connection
        return object : Connection by raw {
            override fun commit() {
                gate(raw)
                raw.commit()
            }
        }
    }
}
