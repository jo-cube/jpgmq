package example

import io.github.jocube.jpgmq.*
import java.sql.Connection
import java.sql.SQLException
import java.time.Duration
import java.util.concurrent.atomic.AtomicBoolean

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

class InvalidOrder(message: String) : Exception(message)

fun processOrders(
    reader: Consumer,
    orders: Topic,
    stopping: AtomicBoolean,
    handle: (Connection, ConsumerRecord) -> Unit,
    putAside: (Connection, ConsumerRecord, InvalidOrder) -> Unit,
) {
    reader.subscribe(orders)
    var retry = false
    while (!stopping.get()) {
        try {
            val batch = reader.poll(Duration.ofSeconds(1))
            if (batch.isEmpty()) continue
            reader.commit(batch) { db ->
                for (record in batch) {
                    if (!retry) {
                        handle(db, record)
                        continue
                    }
                    val before = db.setSavepoint()
                    try {
                        handle(db, record)
                    } catch (bad: InvalidOrder) {
                        db.rollback(before)
                        putAside(db, record, bad)
                    }
                    db.releaseSavepoint(before)
                }
            }
            retry = false
        } catch (_: InvalidOrder) {
            retry = true
        } catch (_: WakeupException) {
            continue
        } catch (error: SQLException) {
            if (error is ExpiredMessagesException || error is DataLossException) throw error
            System.err.println(error)
            Thread.sleep(1000)
        }
    }
}
