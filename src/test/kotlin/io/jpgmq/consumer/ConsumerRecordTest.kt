package io.jpgmq.consumer

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import java.time.Instant

class ConsumerRecordTest {

    private val now = Instant.parse("2025-01-15T10:00:00Z")

    private fun record(
        key: ByteArray? = "k".toByteArray(),
        value: ByteArray? = "v".toByteArray(),
        offset: Long = 1L,
        headers: Map<String, String> = emptyMap()
    ) = ConsumerRecord(
        topicName = "orders",
        partitionNum = 0,
        offset = offset,
        key = key,
        value = value,
        headers = headers,
        producedAt = now
    )

    @Test
    fun `equality with same byte content`() {
        val r1 = record(key = "abc".toByteArray(), value = "xyz".toByteArray())
        val r2 = record(key = "abc".toByteArray(), value = "xyz".toByteArray())
        assertEquals(r1, r2)
        assertEquals(r1.hashCode(), r2.hashCode())
    }

    @Test
    fun `inequality with different key bytes`() {
        val r1 = record(key = "abc".toByteArray())
        val r2 = record(key = "def".toByteArray())
        assertNotEquals(r1, r2)
    }

    @Test
    fun `inequality with different value bytes`() {
        val r1 = record(value = "hello".toByteArray())
        val r2 = record(value = "world".toByteArray())
        assertNotEquals(r1, r2)
    }

    @Test
    fun `null key equals null key`() {
        val r1 = record(key = null)
        val r2 = record(key = null)
        assertEquals(r1, r2)
    }

    @Test
    fun `null key not equal to non-null key`() {
        val r1 = record(key = null)
        val r2 = record(key = "x".toByteArray())
        assertNotEquals(r1, r2)
    }

    @Test
    fun `null value equals null value (tombstone)`() {
        val r1 = record(value = null)
        val r2 = record(value = null)
        assertEquals(r1, r2)
    }

    @Test
    fun `null value not equal to non-null value`() {
        val r1 = record(value = null)
        val r2 = record(value = "x".toByteArray())
        assertNotEquals(r1, r2)
    }

    @Test
    fun `empty byte array is valid and distinct from null`() {
        val r1 = record(key = byteArrayOf())
        val r2 = record(key = null)
        assertNotEquals(r1, r2)
    }

    @Test
    fun `different offsets are not equal`() {
        val r1 = record(offset = 10)
        val r2 = record(offset = 11)
        assertNotEquals(r1, r2)
    }

    @Test
    fun `different headers are not equal`() {
        val r1 = record(headers = mapOf("a" to "1"))
        val r2 = record(headers = mapOf("a" to "2"))
        assertNotEquals(r1, r2)
    }

    @Test
    fun `equality is reflexive`() {
        val r = record()
        assertEquals(r, r)
    }

    @Test
    fun `not equal to different type`() {
        val r = record()
        assertNotEquals(r, "not a record")
    }

    @Test
    fun `not equal to null`() {
        val r = record()
        assertNotEquals(r, null)
    }

    @Test
    fun `hashCode is consistent across same-content records`() {
        val r1 = record(key = "test".toByteArray(), value = "data".toByteArray(), offset = 99)
        val r2 = record(key = "test".toByteArray(), value = "data".toByteArray(), offset = 99)
        assertEquals(r1.hashCode(), r2.hashCode())
    }

    @Test
    fun `records can be used in sets correctly`() {
        val r1 = record(key = "k1".toByteArray(), offset = 1)
        val r2 = record(key = "k1".toByteArray(), offset = 1) // same content
        val r3 = record(key = "k2".toByteArray(), offset = 2) // different

        val set = setOf(r1, r2, r3)
        assertEquals(2, set.size)
    }
}
