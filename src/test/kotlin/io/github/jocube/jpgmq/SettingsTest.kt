package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class SettingsTest {
    @Test fun `all handles default to a bounded request and reject invalid millisecond values`() {
        val timeout = java.time.Duration.ofSeconds(30)
        assertEquals(timeout, PublisherConfig().requestTimeout)
        assertEquals(timeout, ConsumerConfig("g").requestTimeout)
        assertEquals(timeout, MaintenanceConfig().requestTimeout)
        for (bad in listOf(java.time.Duration.ZERO, java.time.Duration.ofNanos(1), java.time.Duration.ofDays(30))) {
            assertThrows(IllegalArgumentException::class.java) { PublisherConfig { requestTimeout = bad } }
            assertThrows(IllegalArgumentException::class.java) { ConsumerConfig("g") { requestTimeout = bad } }
            assertThrows(IllegalArgumentException::class.java) { MaintenanceConfig { requestTimeout = bad } }
        }
    }

    @Test fun `telemetry takes a given instance and stores traces unless told otherwise`() {
        val own = io.opentelemetry.api.OpenTelemetry.noop()
        assertNull(PublisherConfig().openTelemetry)
        assertTrue(PublisherConfig().traceHeaders)
        assertFalse(PublisherConfig { traceHeaders = false }.traceHeaders)
        assertSame(own, PublisherConfig { openTelemetry = own }.openTelemetry)
        assertSame(own, ConsumerConfig("g") { openTelemetry = own }.openTelemetry)
        assertSame(own, MaintenanceConfig { openTelemetry = own }.openTelemetry)
        assertNull(Telemetry.open(own))
    }

    @Test fun `publishing limits follow the topic and pool`() {
        assertEquals(5, PublisherConfig().maxInFlightPerPartition)
        for (invalid in listOf(0, -1)) {
            assertThrows(IllegalArgumentException::class.java) { PublisherConfig { maxInFlightPerPartition = invalid } }
        }
        assertEquals(2, PublisherConfig().maxInFlightRequests)
        assertThrows(IllegalArgumentException::class.java) { PublisherConfig { maxInFlightRequests = 0 } }
        assertEquals(MIB, TopicConfig("t", 1).maxMessageBytes)
        assertEquals(8, TopicConfig("t", 1).segments)
        for (bad in listOf(0, 4 * MIB + 1)) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig("t", 1) { maxMessageBytes = bad } }
        }
        for (bad in listOf(2, 32768)) {
            assertThrows(IllegalArgumentException::class.java) { TopicConfig("t", 1) { segments = bad } }
        }
    }

    @Test fun `published offsets and topics log their identity`() {
        val topic = Topic(17, TopicConfig("events", 4), 500)
        assertEquals("Topic(events, id=17)", topic.toString())
        assertEquals("PublishedRecord(events, partition=2, offset=41)", PublishedRecord(topic, 2, 41).toString())
    }

    @Test fun `bounded fetch`() {
        assertEquals(MIB, ConsumerConfig("g").fetchMaxBytes)
        for (bad in listOf(0, -1)) {
            assertThrows(IllegalArgumentException::class.java) { ConsumerConfig("g") { fetchMaxBytes = bad } }
        }
    }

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
