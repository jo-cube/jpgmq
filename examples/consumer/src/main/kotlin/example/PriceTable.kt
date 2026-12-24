package example

import io.github.jocube.jpgmq.*
import java.time.Duration
import javax.sql.DataSource

fun priceTable(pool: DataSource, prices: Topic): Map<String, Int> =
    Consumer(pool, ConsumerConfig("initial-prices")).use { reader ->
        require(prices.config.cleanupPolicy == CleanupPolicy.COMPACT)
        val table = mutableMapOf<String, Int>()
        reader.subscribe(prices, object : ConsumerRebalanceListener {
            override fun onPartitionsAssigned(partitions: Collection<TopicPartition>) {
                table.clear()
                reader.seekToBeginning(reader.assignment())
            }
        })
        do {
            val batch = reader.poll(Duration.ofSeconds(1))
            for (row in batch) {
                val key = requireNotNull(row.key).decodeToString(throwOnInvalidSequence = true)
                val value = row.value
                if (value == null) table.remove(key) else table[key] = value.decodeToString().toInt()
            }
            reader.commit(batch)
        } while (reader.assignment().size < prices.config.partitions || !reader.isCaughtUp())
        table
    }
