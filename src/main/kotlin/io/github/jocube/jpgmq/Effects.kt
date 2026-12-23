package io.github.jocube.jpgmq

import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.sql.CallableStatement
import java.sql.Connection
import java.sql.DatabaseMetaData
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLException
import java.sql.Savepoint
import java.sql.Statement

// Keep back references such as result.statement.connection inside the same scope.
// This is an API guard for cooperative callers. SQL transaction boundaries are
// independently detected by comparing the PostgreSQL transaction id at ack.
internal class Effects {
    private val owner = Thread.currentThread()
    private var open = true

    fun run(c: Connection, block: ConsumerEffects) {
        try { block.apply(wrap(c) as Connection) } finally { open = false }
    }

    private fun wrap(target: Any?): Any? {
        val type = when (target) {
            is Connection -> Connection::class.java
            is CallableStatement -> CallableStatement::class.java
            is PreparedStatement -> PreparedStatement::class.java
            is Statement -> Statement::class.java
            is ResultSet -> ResultSet::class.java
            is DatabaseMetaData -> DatabaseMetaData::class.java
            else -> return target
        }
        return Proxy.newProxyInstance(type.classLoader, arrayOf(type)) { proxy, method, args ->
            check(open && Thread.currentThread() === owner) { "Connection is only valid on the effects block's thread." }
            when (method.name) {
                "equals" -> proxy === args!![0]
                "hashCode" -> System.identityHashCode(proxy)
                "isWrapperFor" -> false
                "unwrap" -> throw SQLException("Unwrapping an effects connection is unsupported.")
                else -> {
                    if (target is Connection) {
                        when (method.name) {
                            "rollback" -> if (args?.singleOrNull() !is Savepoint) forbidden()
                            "commit", "setAutoCommit", "close", "abort", "endRequest", "beginRequest" -> forbidden()
                        }
                    }
                    try {
                        wrap(if (args == null) method.invoke(target) else method.invoke(target, *args))
                    } catch (error: InvocationTargetException) {
                        throw error.targetException
                    }
                }
            }
        }
    }

    private fun forbidden(): Nothing = throw SQLException("The consumer owns this transaction.")
}
