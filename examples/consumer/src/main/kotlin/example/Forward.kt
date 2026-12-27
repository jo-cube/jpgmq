package example

import io.github.jocube.jpgmq.*
import java.nio.charset.CharacterCodingException
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource

fun forward(reader: Consumer, publisher: Publisher, orders: Topic, invoices: Topic, stopping: AtomicBoolean) {
    reader.subscribe(orders)
    while (!stopping.get()) {
        try {
            val batch = reader.poll(Duration.ofSeconds(1))
            reader.commit(batch) { db ->
                val bills = batch.map { order ->
                    val id = requireNotNull(order.value).decodeToString()
                    PublishRecord(invoices, order.key, "Invoice for $id".toByteArray())
                }
                publisher.publish(db, bills)
            }
        } catch (_: WakeupException) {
            continue
        } catch (error: SQLException) {
            if (error is ExpiredMessagesException || error is DataLossException) throw error
            System.err.println(error)
            Thread.sleep(1000)
        }
    }
}

class InvalidOrder @JvmOverloads constructor(message: String, cause: Throwable? = null) : RuntimeException(message, cause)

fun putAside(db: Connection, record: ConsumerRecord, bad: InvalidOrder) {
    db.prepareStatement("INSERT INTO rejected_orders VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT DO NOTHING").use { insert ->
        insert.setLong(1, record.topic.id)
        insert.setInt(2, record.partition)
        insert.setLong(3, record.offset)
        insert.setBytes(4, record.key)
        insert.setBytes(5, record.value)
        insert.setString(6, bad.message)
        insert.executeUpdate()
    }
}

private fun SQLException.isDataError() = sqlState?.let { it.startsWith("22") || it.startsWith("23") } == true

fun processOrders(
    reader: Consumer,
    orders: Topic,
    stopping: AtomicBoolean,
    handle: (Connection, ConsumerRecord) -> Unit,
    putAside: (Connection, ConsumerRecord, InvalidOrder) -> Unit = ::putAside,
) {
    reader.subscribe(orders)
    var retry = false
    while (!stopping.get()) {
        try {
            val batch = reader.poll(Duration.ofSeconds(1))
            if (batch.isEmpty()) continue
            reader.commit(batch) { db ->
                for (record in batch) {
                    val before = if (retry) db.setSavepoint() else null
                    try {
                        handle(db, record)
                    } catch (error: Exception) {
                        val bad = when {
                            error is InvalidOrder -> error
                            error is CharacterCodingException -> InvalidOrder("Invalid text", error)
                            error is NumberFormatException -> InvalidOrder("Invalid number", error)
                            error is PublicationException && error.cause is IllegalArgumentException ->
                                InvalidOrder("Invalid publication", error)
                            error is SQLException && error.isDataError() ->
                                InvalidOrder("SQLSTATE ${error.sqlState}", error)
                            else -> throw error
                        }
                        if (before == null) throw bad
                        try {
                            db.rollback(before)
                        } catch (rollback: Throwable) {
                            rollback.addSuppressed(bad)
                            throw rollback
                        }
                        putAside(db, record, bad)
                    }
                    if (before != null) db.releaseSavepoint(before)
                }
            }
            retry = false
        } catch (bad: InvalidOrder) {
            if (retry) throw bad
            retry = true
        } catch (_: WakeupException) {
            continue
        } catch (error: SQLException) {
            if (error is ExpiredMessagesException || error is DataLossException) throw error
            if (error.isDataError()) throw error
            System.err.println(error)
            Thread.sleep(1000)
        }
    }
}

fun retryOrder(
    pool: DataSource,
    topicId: Long,
    partition: Int,
    offset: Long,
    handle: (Connection, ByteArray?, ByteArray?) -> Unit,
) {
    pool.transaction { db ->
        db.prepareStatement("""
            DELETE FROM rejected_orders WHERE topic_id=? AND part=? AND source_offset=?
            RETURNING key_bytes, value_bytes
        """).use { delete ->
            delete.setLong(1, topicId)
            delete.setInt(2, partition)
            delete.setLong(3, offset)
            delete.executeQuery().use { row ->
                if (row.next()) handle(db, row.getBytes(1), row.getBytes(2))
            }
        }
    }
}
