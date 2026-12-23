package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

internal class HeadersTest {
    @Test fun roundTrip() {
        val topic = Topic(1, TopicConfig("test", 1), 500, 8)
        val headers = listOf(Header("é\u0000\"\\🙂", "a\t\\\n".toByteArray()), Header("", byteArrayOf()),
            Header("", byteArrayOf(0, -1)), Header("", "🙂".toByteArray()))
        val decoded = decodeHeaders(Message(PublishRecord(topic, null, headers = headers)).headers)
        assertEquals(headers.map { it.name }, decoded.map { it.name })
        for ((expected, actual) in headers.zip(decoded)) assertArrayEquals(expected.value, actual.value)
        assertTrue(decodeHeaders(null).isEmpty())
    }

    @Test fun malformed() {
        for (value in listOf("", "[]", "[", "[[\"x\",null]]", "[[\"x\",\"y\"]]!", "[[\"x\",\"\\u0000\"]]",
            "[[\"x\",\"\\q\"]]", "[[\"x\",\"y\"],]", "[[\"x\",{\"hex\":\"fa1\"}]]", "[[\"x\",{\"hex\":\"Fg\"}]]")) {
            assertThrows(IllegalArgumentException::class.java, { decodeHeaders(value) }, value)
        }
    }
}
