package example

import io.github.jocube.jpgmq.*
import java.sql.SQLException
import java.time.Duration
import javax.sql.DataSource

fun priceTable(pool: DataSource, prices: Topic, groupId: String): Map<String, Int> {
    var snapshot: Map<String, Int>? = null
    watchPrices(pool, prices, groupId, { snapshot == null }) { if (it != null) snapshot = it }
    return checkNotNull(snapshot)
}

fun watchPrices(
    pool: DataSource,
    prices: Topic,
    groupId: String,
    running: () -> Boolean,
    show: (Map<String, Int>?) -> Unit,
) {
    require(prices.config.cleanupPolicy == CleanupPolicy.COMPACT)
    val table = mutableMapOf<String, Int>()
    var visible = false
    fun withdraw() {
        visible = false
        show(null)
    }
    withdraw()
    try {
        Consumer(pool, ConsumerConfig(groupId)).use { reader ->
            reader.subscribe(prices, object : ConsumerRebalanceListener {
                override fun onPartitionsRevoked(partitions: Collection<TopicPartition>) {
                    withdraw()
                }

                override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                    withdraw()
                    table.clear()
                    reader.seekToBeginning(reader.assignment())
                }
            })
            while (running()) {
                val batch = reader.poll(Duration.ofSeconds(1))
                for (row in batch) {
                    val key = requireNotNull(row.key).decodeToString(throwOnInvalidSequence = true)
                    val value = row.value
                    if (value == null) table.remove(key) else table[key] = value.decodeToString().toInt()
                }
                reader.commit(batch)
                val ready = reader.assignment().size == prices.config.partitions && reader.isCaughtUp()
                if (!ready && visible) withdraw()
                if (ready && (!visible || batch.isNotEmpty())) {
                    show(table.toMap())
                    visible = true
                }
            }
        }
    } finally {
        show(null)
    }
}

fun followPrices(
    pool: DataSource,
    prices: Topic,
    groupId: String,
    running: () -> Boolean,
    show: (Map<String, Int>?) -> Unit,
) {
    while (running()) {
        try {
            watchPrices(pool, prices, groupId, running, show)
        } catch (error: SQLException) {
            if (error is DataLossException) throw error
            System.err.println(error)
            if (running()) Thread.sleep(1000)
        }
    }
}
