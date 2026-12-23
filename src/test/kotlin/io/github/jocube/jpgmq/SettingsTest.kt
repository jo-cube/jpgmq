package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class SettingsTest {
    @Test fun `only required arguments are positional and option changes cannot escape`() {
        lateinit var captured: ConsumerConfig.Options
        val config = ConsumerConfig("group") {
            captured = this
            maxPollRecords = 17
        }
        captured.maxPollRecords = 1
        assertEquals(17, config.maxPollRecords)
        assertFalse(TopicConfig("events", 2) { keyLookup = false }.keyLookup)
        assertEquals(42L, PublisherConfig { bufferMemory = 42 }.bufferMemory)
        for (type in listOf(Topic::class, TopicConfig::class, PublishedRecord::class,
            ConsumerConfig::class, PublisherConfig::class)) {
            assertFalse(type.java.methods.any { it.name.startsWith("copy") })
        }
    }
}
