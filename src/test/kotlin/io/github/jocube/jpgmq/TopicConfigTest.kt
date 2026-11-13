package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.time.Duration

class TopicConfigTest {
    @Test
    fun `valid metadata includes boundary values`() {
        assertEquals(null, TopicConfig("a", 1).retention)
        TopicConfig("._-09AZaz".repeat(27), Int.MAX_VALUE, true, Duration.ofMillis(1))
        TopicConfig("a".repeat(249), 1, retention = Duration.ofMillis(Long.MAX_VALUE))
        TopicPartition(Long.MAX_VALUE, Int.MAX_VALUE)
    }

    @Test
    fun `invalid names and partition counts are refused`() {
        for (name in listOf("", ".", "..", "has space", "has\nnewline", "has\u0000nul", "é", "a".repeat(250))) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig(name, 1) }
        }
        for (count in listOf(0, -1, Int.MIN_VALUE)) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig("valid", count) }
        }
    }

    @Test
    fun `retention requires positive whole milliseconds that fit in a Long`() {
        for (retention in listOf(
            Duration.ZERO,
            Duration.ofMillis(-1),
            Duration.ofNanos(1),
            Duration.ofNanos(1_000_001),
            Duration.ofMillis(Long.MAX_VALUE).plusMillis(1),
            Duration.ofSeconds(Long.MAX_VALUE),
        )) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig("valid", 1, retention = retention) }
        }
    }

    @Test
    fun `partition addresses reject invalid identities and negative partitions`() {
        assertThrows(IllegalArgumentException::class.java) { TopicPartition(0, 0) }
        assertThrows(IllegalArgumentException::class.java) { TopicPartition(-1, 0) }
        assertThrows(IllegalArgumentException::class.java) { TopicPartition(1, -1) }
    }
}
