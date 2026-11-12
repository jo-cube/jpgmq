package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Test

class PublishRecordTest {
    @Test
    fun `headers compare byte contents including repeated names and empty values`() {
        val first = Header("kind", byteArrayOf(0, -1))
        val second = Header("kind", byteArrayOf(0, -1))
        assertEquals(first, second)
        assertEquals(first.hashCode(), second.hashCode())
        assertEquals(1, setOf(first, second).size)
        assertNotEquals(first, second.copy(name = "other"))
        assertNotEquals(first, second.copy(value = byteArrayOf(0, 1)))
        assertEquals(Header("", byteArrayOf()), Header("", byteArrayOf()))
    }

    @Test
    fun `record equality compares binary contents and preserves null empty header order and partition distinctions`() {
        val first = PublishRecord(byteArrayOf(1), byteArrayOf(2), listOf(Header("h", byteArrayOf(3)), Header("h", byteArrayOf(4))), 0)
        val second = PublishRecord(byteArrayOf(1), byteArrayOf(2), listOf(Header("h", byteArrayOf(3)), Header("h", byteArrayOf(4))), 0)
        assertEquals(first, second)
        assertEquals(first.hashCode(), second.hashCode())
        assertEquals(1, setOf(first, second).size)
        assertEquals(PublishRecord(null), PublishRecord(null))
        assertNotEquals(PublishRecord(null), PublishRecord(byteArrayOf()))
        assertNotEquals(PublishRecord(null, key = null), PublishRecord(null, key = byteArrayOf()))
        assertNotEquals(first, second.copy(value = byteArrayOf(0)))
        assertNotEquals(first, second.copy(key = byteArrayOf(0)))
        assertNotEquals(first, second.copy(headers = second.headers.reversed()))
        assertNotEquals(first, second.copy(partition = 1))
        assertNotEquals(first, second.copy(partition = null))
    }
}
