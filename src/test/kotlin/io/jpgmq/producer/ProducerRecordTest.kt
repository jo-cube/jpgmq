package io.jpgmq.producer

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.assertThrows

class ProducerRecordTest {

    @Test
    fun `valid headers pass construction`() {
        val record = ProducerRecord(
            key = "key".toByteArray(),
            value = "value".toByteArray(),
            headers = mapOf("user-id" to "123", "trace" to "abc")
        )
        assertEquals(mapOf("user-id" to "123", "trace" to "abc"), record.headers)
    }

    @Test
    fun `empty headers pass construction`() {
        val record = ProducerRecord(
            key = null,
            value = "data".toByteArray(),
            headers = emptyMap()
        )
        assertEquals(emptyMap<String, String>(), record.headers)
    }

    @Test
    fun `default headers are empty`() {
        val record = ProducerRecord(value = "data".toByteArray())
        assertEquals(emptyMap<String, String>(), record.headers)
    }

    @Test
    fun `header key with _otel_ prefix throws IllegalArgumentException`() {
        val ex = assertThrows<IllegalArgumentException> {
            ProducerRecord(
                value = "data".toByteArray(),
                headers = mapOf("_otel_traceparent" to "00-abc-def-01")
            )
        }
        assertTrue(ex.message!!.contains("_otel_"))
    }

    @Test
    fun `header key with _otel_ prefix among other valid keys throws`() {
        assertThrows<IllegalArgumentException> {
            ProducerRecord(
                value = "data".toByteArray(),
                headers = mapOf(
                    "valid-key" to "value",
                    "_otel_tracestate" to "vendor=value"
                )
            )
        }
    }

    @Test
    fun `header key starting with _otel but not _otel_ is allowed`() {
        val record = ProducerRecord(
            value = "data".toByteArray(),
            headers = mapOf("_otel" to "not reserved without underscore suffix")
        )
        assertEquals("not reserved without underscore suffix", record.headers["_otel"])
    }

    @Test
    fun `null key is allowed`() {
        val record = ProducerRecord(key = null, value = "data".toByteArray())
        assertNull(record.key)
    }

    @Test
    fun `null value is allowed (tombstone)`() {
        val record = ProducerRecord(key = "key".toByteArray(), value = null)
        assertNull(record.value)
    }

    @Test
    fun `equals compares ByteArray by content`() {
        val r1 = ProducerRecord(
            key = "key".toByteArray(),
            value = "value".toByteArray(),
            headers = mapOf("h" to "v")
        )
        val r2 = ProducerRecord(
            key = "key".toByteArray(),
            value = "value".toByteArray(),
            headers = mapOf("h" to "v")
        )
        assertEquals(r1, r2)
    }

    @Test
    fun `equals detects different key content`() {
        val r1 = ProducerRecord(key = "a".toByteArray(), value = "v".toByteArray())
        val r2 = ProducerRecord(key = "b".toByteArray(), value = "v".toByteArray())
        assertNotEquals(r1, r2)
    }

    @Test
    fun `equals detects different value content`() {
        val r1 = ProducerRecord(key = "k".toByteArray(), value = "a".toByteArray())
        val r2 = ProducerRecord(key = "k".toByteArray(), value = "b".toByteArray())
        assertNotEquals(r1, r2)
    }

    @Test
    fun `equals handles null key correctly`() {
        val r1 = ProducerRecord(key = null, value = "v".toByteArray())
        val r2 = ProducerRecord(key = null, value = "v".toByteArray())
        val r3 = ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray())
        assertEquals(r1, r2)
        assertNotEquals(r1, r3)
    }

    @Test
    fun `equals handles null value correctly`() {
        val r1 = ProducerRecord(key = "k".toByteArray(), value = null)
        val r2 = ProducerRecord(key = "k".toByteArray(), value = null)
        val r3 = ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray())
        assertEquals(r1, r2)
        assertNotEquals(r1, r3)
    }

    @Test
    fun `hashCode is consistent for equal objects`() {
        val r1 = ProducerRecord(
            key = "key".toByteArray(),
            value = "value".toByteArray(),
            headers = mapOf("h" to "v")
        )
        val r2 = ProducerRecord(
            key = "key".toByteArray(),
            value = "value".toByteArray(),
            headers = mapOf("h" to "v")
        )
        assertEquals(r1.hashCode(), r2.hashCode())
    }

    @Test
    fun `hashCode handles null key and value`() {
        val r1 = ProducerRecord(key = null, value = null)
        val r2 = ProducerRecord(key = null, value = null)
        assertEquals(r1.hashCode(), r2.hashCode())
    }
}
