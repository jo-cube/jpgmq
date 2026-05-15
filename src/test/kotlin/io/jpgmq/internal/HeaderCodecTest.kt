package io.jpgmq.internal

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

class HeaderCodecTest {

    @Test
    fun `toJson with non-empty map produces valid JSON`() {
        val headers = mapOf("user-id" to "123", "correlation" to "abc-def")
        val json = HeaderCodec.toJson(headers)

        assertNotNull(json)
        assertTrue(json!!.startsWith("{"))
        assertTrue(json.endsWith("}"))
        assertTrue(json.contains("\"user-id\":\"123\""))
        assertTrue(json.contains("\"correlation\":\"abc-def\""))
    }

    @Test
    fun `toJson with empty map returns null`() {
        val result = HeaderCodec.toJson(emptyMap())
        assertNull(result)
    }

    @Test
    fun `fromJson with null returns emptyMap`() {
        val result = HeaderCodec.fromJson(null)
        assertEquals(emptyMap<String, String>(), result)
    }

    @Test
    fun `fromJson with empty string returns emptyMap`() {
        val result = HeaderCodec.fromJson("")
        assertEquals(emptyMap<String, String>(), result)
    }

    @Test
    fun `round-trip preserves all entries`() {
        val original = mapOf(
            "key1" to "value1",
            "key2" to "value2",
            "trace-id" to "abc-123-def"
        )
        val json = HeaderCodec.toJson(original)
        val restored = HeaderCodec.fromJson(json)
        assertEquals(original, restored)
    }

    @Test
    fun `round-trip with single entry`() {
        val original = mapOf("only" to "one")
        val json = HeaderCodec.toJson(original)
        val restored = HeaderCodec.fromJson(json)
        assertEquals(original, restored)
    }

    @Test
    fun `escapes double quotes in values`() {
        val headers = mapOf("msg" to """hello "world"""")
        val json = HeaderCodec.toJson(headers)!!

        assertTrue(json.contains("""hello \"world\""""))

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `escapes double quotes in keys`() {
        val headers = mapOf("""key"name""" to "value")
        val json = HeaderCodec.toJson(headers)!!

        assertTrue(json.contains("""key\"name"""))

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `escapes backslashes`() {
        val headers = mapOf("path" to "C:\\Users\\test")
        val json = HeaderCodec.toJson(headers)!!

        assertTrue(json.contains("""C:\\Users\\test"""))

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `escapes newlines and tabs`() {
        val headers = mapOf("multi" to "line1\nline2\ttab")
        val json = HeaderCodec.toJson(headers)!!

        assertTrue(json.contains("\\n"))
        assertTrue(json.contains("\\t"))

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `escapes control characters as unicode`() {
        val headers = mapOf("ctrl" to "\u0001\u001F")
        val json = HeaderCodec.toJson(headers)!!

        assertTrue(json.contains("\\u0001"))
        assertTrue(json.contains("\\u001f"))

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `handles carriage return and form feed`() {
        val headers = mapOf("cr" to "a\rb", "ff" to "c\u000Cd")
        val json = HeaderCodec.toJson(headers)!!

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `preserves unicode characters`() {
        val headers = mapOf("emoji" to "\uD83D\uDE80", "jp" to "\u3053\u3093\u306B\u3061\u306F")
        val json = HeaderCodec.toJson(headers)!!

        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `handles otel-prefixed keys`() {
        val headers = mapOf(
            "_otel_traceparent" to "00-abc-def-01",
            "_otel_tracestate" to "vendor=value"
        )
        val json = HeaderCodec.toJson(headers)!!
        val restored = HeaderCodec.fromJson(json)
        assertEquals(headers, restored)
    }

    @Test
    fun `fromJson handles whitespace in JSON`() {
        val json = """{ "key1" : "val1" , "key2" : "val2" }"""
        val result = HeaderCodec.fromJson(json)
        assertEquals(mapOf("key1" to "val1", "key2" to "val2"), result)
    }
}
