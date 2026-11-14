package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.nio.file.Files
import java.nio.file.Path

// Fixed, bounded comparisons of allocation and complete publication, using the current code.
internal object AllocationBenchmark {
    fun run(label: String) {
        require(label.matches(Regex("[a-z-]+")))
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource = database.source
                maximumPoolSize = 2
                minimumIdle = 2
            }).use { pool ->
                Jpgmq.initialize(pool)
                val b = DeliveryBenchmark
                val durability = b.scalar(pool, "SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')")
                check(durability == "on:on:on")
                val walStart = b.scalar(pool, "SELECT pg_current_wal_insert_lsn()")
                val samples = listOf(1, 8, 64, 256).map { partitions ->
                    val topic = pool.connection.use { connection ->
                        connection.autoCommit = false
                        Jpgmq.createTopic(connection, TopicConfig("allocation-$partitions", partitions)).also { connection.commit() }
                    }
                    val counts = (0 until partitions).associate { TopicPartition(topic.id, it) to 256 / partitions }
                    val allocation = timings {
                        pool.connection.use { connection ->
                            connection.autoCommit = false
                            val ranges = Jpgmq.reserveOffsets(connection, counts)
                            check(ranges.size == partitions && ranges.values.sumOf { it.last - it.first + 1 } == 256L)
                            connection.rollback() // Allocation alone must never commit missing records.
                        }
                    }
                    val publisher = Publisher(pool, topic)
                    val records = List(256) { PublishRecord(ByteArray(256), partition = it % partitions) }
                    val publication = timings { check(publisher.publish(records).size == records.size) }
                    val expectedEnd = (32 + 3 * 128) * 256L / partitions
                    check(b.scalar(pool, "SELECT count(*) FROM jpgmq.topic_${topic.id}").toLong() == expectedEnd * partitions)
                    check(b.scalar(pool, "SELECT bool_and(next_offset=$expectedEnd) FROM jpgmq.partition_offsets WHERE topic_id=${topic.id}") == "t")
                    check(b.scalar(pool, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$walStart')").toLong() < 512L * 1024 * 1024)
                    mapOf("partitions" to partitions, "allocation_rollback_ms" to allocation, "publish_256_ms" to publication)
                }
                val result = mapOf("label" to label, "server" to b.scalar(pool, "SHOW server_version"),
                    "durability" to durability, "warmup" to 32, "trials" to 3, "iterations_per_trial" to 128,
                    "samples" to samples,
                    "wal_bytes" to b.scalar(pool, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$walStart')").toLong())
                val directory = Path.of("build/benchmarks/allocation")
                Files.createDirectories(directory)
                Files.writeString(directory.resolve("$label.json"), b.json(result) + "\n")
                println("ALLOCATION " + b.json(result))
            }
        }
    }

    private fun timings(action: () -> Unit): List<Double> {
        repeat(32) { action() }
        return List(3) {
            val start = System.nanoTime()
            repeat(128) { action() }
            (System.nanoTime() - start) / 1e6 / 128
        }
    }
}
