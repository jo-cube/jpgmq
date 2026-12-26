package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

internal class HeadersTest {
    @Test fun roundTrip() {
        val topic = Topic(1, TopicConfig("test", 1), 500)
        val headers = listOf(Header("é\u0000\"\\🙂", "a\t\\\n".toByteArray()), Header("", byteArrayOf()),
            Header("", byteArrayOf(0, -1)), Header("", "🙂".toByteArray()))
        val decoded = decodeHeaders(Message(PublishRecord(topic, null, null, headers = headers)).headers)
        assertEquals(headers.map { it.name }, decoded.map { it.name })
        for ((expected, actual) in headers.zip(decoded)) assertArrayEquals(expected.value, actual.value)
        assertTrue(decodeHeaders(null).isEmpty())
    }

    @Test fun `trace headers join and leave without touching the others`() {
        val topic = Topic(1, TopicConfig("test", 1) { maxMessageBytes = 100 }, 500)
        val added = listOf(Header("traceparent", "00-é".toByteArray()), Header("tracestate", "a=b".toByteArray()))
        val trace = TraceHeaders(encodeHeaders(added, 1000)!!)
        for (own in listOf(emptyList(), listOf(Header("a", byteArrayOf(-1)), Header("", byteArrayOf())))) {
            val record = PublishRecord(topic, null, ByteArray(3), headers = own)
            val expected = Message(PublishRecord(topic, null, ByteArray(3), headers = own + added))
            val message = Message(record)
            val before = message.headers to message.bytes
            assertEquals(0, message.attach(trace, expected.bytes - message.bytes - 1))
            assertEquals(before, message.headers to message.bytes)
            val cost = message.attach(trace, 1000)
            assertEquals(expected.headers to expected.bytes, message.headers to message.bytes)
            message.detach(trace, cost)
            assertEquals(before, message.headers to message.bytes)
        }
        assertEquals("b", HeaderGetter.get(listOf(Header("x", "a".toByteArray()), Header("x", "b".toByteArray())), "x"))
        assertNull(HeaderGetter.get(emptyList(), "x"))
    }

    @Test fun `only access decodes and each record owns its bytes`() {
        val partition = TopicPartition(Topic(1, TopicConfig("test", 1), 500), 0)
        fun record(text: String?) = ConsumerRecord(partition, 0, java.time.Instant.EPOCH, null, null, text)
        val bad = record("truncated")
        assertThrows(IllegalArgumentException::class.java) { bad.headers }
        assertTrue(record(null).headers.isEmpty())
        val wire = """[["x","a"],["x","b"],["y","c"]]"""
        val first = record(wire)
        val second = record(wire)
        assertEquals(listOf("x", "x", "y"), HeaderGetter.keys(first.headers))
        val bytes = first.headers.last().value
        bytes[0] = 0
        assertSame(bytes, first.headers.last().value)
        assertEquals("c", HeaderGetter.get(second.headers, "y"))
    }

    @Test fun malformed() {
        for (value in listOf("", "[]", "[", "[[\"x\",null]]", "[[\"x\",\"y\"]]!", "[[\"x\",\"\\u0000\"]]",
            "[[\"x\",\"\\q\"]]", "[[\"x\",\"y\"],]", "[[\"x\",{\"hex\":\"fa1\"}]]", "[[\"x\",{\"hex\":\"Fg\"}]]")) {
            assertThrows(IllegalArgumentException::class.java, { decodeHeaders(value) }, value)
        }
    }
}
