package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Test

class RecordEncodingTest {
    @Test fun `positional record takes the key before the value and allows a value alone`() {
        val topic = Topic(1, TopicConfig("orders", 1), 1)
        val key = byteArrayOf(1)
        val value = byteArrayOf(2)
        val keyed = PublishRecord(topic, key, value)
        assertArrayEquals(key, keyed.key)
        assertArrayEquals(value, keyed.value)
        val plain = PublishRecord(topic, value)
        assertEquals(null, plain.key)
        assertArrayEquals(value, plain.value)
    }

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

    @Test fun `Kafka Murmur2 vectors`() {
        for ((key, hash) in mapOf(
            "21" to -973932308, "foobar" to -790332482, "a-little-bit-long-string" to -985981536,
            "a-little-bit-longer-string" to -1486304829, "abc" to 479470107,
        )) assertEquals(hash, murmur2(key.toByteArray()))
    }
}
