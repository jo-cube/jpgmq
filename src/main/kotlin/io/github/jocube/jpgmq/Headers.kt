package io.github.jocube.jpgmq

import io.opentelemetry.context.propagation.TextMapGetter
import java.nio.charset.CharacterCodingException
import java.util.HexFormat

/** One ordered header. Names can repeat. Values are binary. The publisher copies them at admission. */
public class Header(public val name: String, public val value: ByteArray)

// JSON pairs retain duplicates and order. PostgreSQL json preserves escaped NUL in names.
internal fun encodeHeaders(headers: List<Header>, remaining: Int): String? {
    if (headers.isEmpty()) return null
    val hex = HexFormat.of()
    return buildString {
        fun string(text: String) {
            append('"')
            for (c in text) {
                when {
                    c == '"' || c == '\\' -> append('\\').append(c)
                    c < ' ' -> append("\\u").append(hex.toHexDigits(c))
                    else -> append(c)
                }
            }
            append('"')
        }
        append('[')
        for ((index, header) in headers.withIndex()) {
            val value = header.value
            require(length + header.name.length.toLong() + value.size <= remaining) { "Headers exceed message limit." }
            require(Charsets.UTF_8.newEncoder().canEncode(header.name)) { "Invalid UTF-8 header name." }
            if (index > 0) append(',')
            append('[')
            string(header.name)
            append(',')
            val text = try {
                value.decodeToString(throwOnInvalidSequence = true)
            } catch (_: CharacterCodingException) { null }
            if (text != null && '\u0000' !in text) string(text)
            else append("{\"hex\":\"").append(hex.formatHex(value)).append("\"}")
            append(']')
        }
        append(']')
        require(length <= remaining) { "Headers exceed message limit." }
    }
}

// Shared string reader for encoded headers and PostgreSQL's flat cleanup replies.
internal class JsonCursor(val text: String) {
    var i = 0
    fun next(): Char = text.getOrNull(i++) ?: throw IllegalArgumentException("Truncated JSON")
    fun expect(c: Char) = require(next() == c) { "Malformed JSON at $i" }
    fun hex(): Int {
        val c = next()
        require(c in '0'..'9' || c in 'a'..'f') { "Invalid hexadecimal digit at $i." }
        return c.digitToInt(16)
    }
    fun string(): String {
        expect('"')
        val start = i
        var part = i
        var builder: StringBuilder? = null
        while (true) {
            val c = next()
            require(c >= ' ') { "Unescaped control character in header at $i." }
            when (c) {
                '"' -> return builder?.append(text, part, i - 1)?.toString() ?: text.substring(start, i - 1)
                '\\' -> {
                    val result = builder ?: StringBuilder().also { builder = it }
                    result.append(text, part, i - 1)
                    when (val escaped = next()) {
                        '"', '\\' -> result.append(escaped)
                        'n' -> result.append('\n')
                        'r' -> result.append('\r')
                        't' -> result.append('\t')
                        'b' -> result.append('\b')
                        'f' -> result.append('\u000c')
                        'u' -> {
                            expect('0')
                            expect('0')
                            val code = hex() * 16 + hex()
                            require(code < 32) { "Unexpected JSON escape at $i." }
                            result.append(code.toChar())
                        }
                        else -> throw IllegalArgumentException("Unexpected JSON escape")
                    }
                    part = i
                }
            }
        }
    }
}

// Only the wire grammar written by encodeHeaders. No arbitrary objects, numbers or recursion.
internal fun decodeHeaders(text: String?): List<Header> {
    if (text == null) return emptyList()
    return JsonCursor(text).headers()
}

private fun JsonCursor.headers(): List<Header> {
    require(Charsets.UTF_8.newEncoder().canEncode(text)) { "Invalid UTF-8 in stored headers." }
    expect('[')
    return buildList {
        do {
            expect('[')
            val name = string()
            expect(',')
            val bytes = if (text.getOrNull(i) == '{') {
                for (c in "{\"hex\":\"") expect(c)
                val start = i
                while (text.getOrNull(i) != '"') hex()
                val result = HexFormat.of().parseHex(text, start, i)
                expect('"')
                expect('}')
                result
            } else string().also { require('\u0000' !in it) { "NUL in text header. Use binary encoding." } }.toByteArray()
            expect(']')
            add(Header(name, bytes))
        } while (text.getOrNull(i) == ',' && next() == ',')
        expect(']')
        require(i == text.length) { "Unexpected data after headers at $i." }
    }
}

/** Encoded trace headers, ready to join the headers of a message. */
internal class TraceHeaders(encoded: String) {
    private val alone = encoded
    private val size = encoded.toByteArray().size

    fun cost(headers: String?): Int = if (headers == null) size else size - 1
    fun join(headers: String?): String = if (headers == null) alone else headers.dropLast(1) + "," + alone.drop(1)
    fun remove(headers: String): String? =
        if (headers.length == alone.length) null else headers.dropLast(alone.length) + "]"
}

/** Reads trace headers for an OpenTelemetry propagator. The last of several headers with one name counts. */
public object HeaderGetter : TextMapGetter<List<Header>> {
    @Suppress("OVERRIDE_DEPRECATION") // Required by earlier TextMapGetter versions.
    override fun keys(carrier: List<Header>): Iterable<String> = carrier.map { it.name }

    override fun get(carrier: List<Header>?, key: String): String? =
        carrier?.lastOrNull { it.name == key }?.value?.decodeToString()
}
