package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.util.HexFormat

class RecordEncodingTest {
    @Test
    fun `Murmur3 matches original SMHasher x86_32 seed zero vectors including high bytes and tails`() {
        val vectors = mapOf(
            0 to "00000000", 1 to "514e28b7", 2 to "70e1a2c0", 3 to "51d4d0d7",
            4 to "f4c0ec39", 5 to "cca4dccb", 7 to "8d7e4914", 8 to "d161d673",
            15 to "5bd6952d", 16 to "191573dd", 17 to "cbe58dc6", 31 to "64426ad6",
            32 to "cac37638", 255 to "6334b600", 256 to "e40a0e56",
        )
        for ((size, expected) in vectors) {
            assertEquals(expected.toLong(16).toInt(), murmur3(ByteArray(size) { it.toByte() }), "length $size")
        }
        assertEquals(0xf6a5c420L.toInt(), murmur3("foo".toByteArray()))
        assertEquals(0x248bfa47, murmur3("hello".toByteArray()))
    }

    @Test
    fun `headers have a stable versioned binary representation with repeated and empty names`() {
        val headers = listOf(Header("a", byteArrayOf(0, -1)), Header("a", byteArrayOf()), Header("", byteArrayOf(-128)))
        assertEquals(
            "010000000300000001610000000200ff000000016100000000000000000000000180",
            HexFormat.of().formatHex(encodeHeaders(headers)),
        )
        assertEquals("0100000000", HexFormat.of().formatHex(encodeHeaders(emptyList())))
        assertThrows(IllegalArgumentException::class.java) { encodeHeaders(listOf(Header("\uD800", byteArrayOf()))) }
    }
}
