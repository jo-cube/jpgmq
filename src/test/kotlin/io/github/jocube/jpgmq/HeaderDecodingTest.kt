package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test

class HeaderDecodingTest {
    @Test
    fun `headers round trip including repeated empty and binary fields`() {
        val headers = listOf(Header("", byteArrayOf()), Header("\u0000é", byteArrayOf(-1, 0)), Header("\u0000é", byteArrayOf(1)))
        assertEquals(headers, decodeHeaders(encodeHeaders(headers)))
        assertEquals(emptyList<Header>(), decodeHeaders(encodeHeaders(emptyList())))
    }

    @Test
    fun `malformed frames fail without trusting counts lengths or UTF-8`() {
        listOf(
            "", "01", "0200000000", "01ffffffff", "017fffffff", "0100000001", "010000000000",
            "0100000001ffffffff00000000", "01000000017fffffff00000000",
            "010000000100000001ff00000000", "01000000010000000000000002ff",
        ).forEach { frame ->
            val bytes = frame.chunked(2).map { it.toInt(16).toByte() }.toByteArray()
            assertThrows(IllegalArgumentException::class.java, { decodeHeaders(bytes) }, frame)
        }
    }
}
