package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.time.Duration

class TopicConfigTest {
    @Test
    fun `valid metadata includes boundary values`() {
        assertEquals(null, TopicConfig("a", 1).retention)
        TopicConfig("._-09AZaz".repeat(27), Int.MAX_VALUE, true, compactionLag = Duration.ofMillis(1), tombstoneRetention = Duration.ofMillis(1))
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

    @Test
    fun `compaction defaults preserve deletion history without disabling folding`() {
        val config = TopicConfig("state", 2, compacted = true)
        assertEquals(Duration.ZERO, config.compactionLag)
        assertEquals(null, config.tombstoneRetention)
        assertThrows(IllegalArgumentException::class.java) { config.copy(retention = Duration.ofDays(1)) }
        assertThrows(IllegalArgumentException::class.java) { config.copy(compactionLag = Duration.ofMillis(-1)) }
        assertThrows(IllegalArgumentException::class.java) { config.copy(compactionLag = Duration.ofNanos(1)) }
        assertThrows(IllegalArgumentException::class.java) { config.copy(tombstoneRetention = Duration.ZERO) }
        assertThrows(IllegalArgumentException::class.java) { config.copy(tombstoneRetention = Duration.ofNanos(1)) }
        assertThrows(IllegalArgumentException::class.java) { TopicConfig("plain", 1, compactionLag = Duration.ofMillis(1)) }
        assertThrows(IllegalArgumentException::class.java) { TopicConfig("plain", 1, tombstoneRetention = Duration.ofDays(1)) }
    }

    @Test
    fun `rotation uses retention time for plain history and bounded physical windows for compacted history`() {
        assertEquals(Duration.ofDays(1), rotationInterval(TopicConfig("forever", 1)))
        assertEquals(Duration.ofHours(1), rotationInterval(TopicConfig("day", 1, retention = Duration.ofDays(1))))
        assertEquals(Duration.ofDays(7).dividedBy(64), rotationInterval(TopicConfig("week", 1, retention = Duration.ofDays(7))))
        assertEquals(Duration.ofDays(1), rotationInterval(TopicConfig("long", 1, retention = Duration.ofMillis(Long.MAX_VALUE))))
        assertEquals(Duration.ofMinutes(15), rotationInterval(TopicConfig("state", 1, compacted = true)))
        assertEquals(256L * 1024 * 1024 * 1024, rotationBytes(TopicConfig("day", 1)))
        assertEquals(1024L * 1024 * 1024, rotationBytes(TopicConfig("state", 1, compacted = true)))
    }
}
