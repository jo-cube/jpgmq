package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Duration

class TopicConfigTest {
    @Test fun `defaults and boundaries`() {
        val config = TopicConfig("a", 1)
        assertEquals(Duration.ofDays(7), config.retention)
        assertEquals(CleanupPolicy.DELETE, config.cleanupPolicy)
        assertEquals(Duration.ZERO, config.minCompactionLag)
        assertEquals(Duration.ofDays(7), config.maxCompactionLag)
        assertEquals(0.5, config.minCleanableDirtyRatio)
        assertEquals(Duration.ofDays(1), config.deleteRetention)
        assertEquals(Partitioner.MURMUR2, config.partitioner)
        assertEquals(Compression.LZ4, config.compression)
        assertTrue(config.keyLookup)
        TopicConfig("a".repeat(249), Int.MAX_VALUE) { retention = Duration.ofMillis(Long.MAX_VALUE) }
        assertEquals(listOf(45, 130, 301, 500, 500), listOf(1024, 2048, 4096, 8192, 16384).map(::rowLimit))
    }

    @Test fun `compaction settings must agree`() {
        fun reject(configure: Configure<TopicConfig.Options>) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig("a", 1, configure) }
        }
        reject { maxCompactionLag = Duration.ZERO }
        reject { minCompactionLag = Duration.ofDays(8) }
        reject { cleanupPolicy = CleanupPolicy.COMPACT_DELETE; minCompactionLag = Duration.ofDays(2); retention = Duration.ofDays(1) }
        for (bad in listOf(Duration.ofNanos(1), Duration.ofMillis(-1), Duration.ofSeconds(Long.MAX_VALUE))) {
            reject { minCompactionLag = bad }
            reject { maxCompactionLag = bad }
            reject { deleteRetention = bad }
        }
        for (ratio in listOf(-0.1, 1.01, Double.NaN, Double.POSITIVE_INFINITY)) reject { minCleanableDirtyRatio = ratio }
    }

    @Test fun `reject invalid topics`() {
        for (name in listOf("", ".", "..", "a b", "a\n", "é", "a".repeat(250))) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig(name, 1) }
        }
        assertThrows(IllegalArgumentException::class.java) { TopicConfig("a", 0) }
        for (bad in listOf(Duration.ZERO, Duration.ofMillis(-1), Duration.ofNanos(1), Duration.ofSeconds(Long.MAX_VALUE))) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig("a", 1) { retention = bad } }
        }
    }
}
