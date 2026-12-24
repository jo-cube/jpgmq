package io.github.jocube.jpgmq

import java.util.HexFormat

// Only the wire grammar written by Message. No arbitrary objects, numbers or recursion.
internal fun decodeHeaders(text: String?): List<Header> {
    if (text == null) return emptyList()
    var i = 0
    fun next(): Char = text.getOrNull(i++) ?: throw IllegalArgumentException("Truncated header JSON")
    fun expect(c: Char) = require(next() == c) { "Malformed header at $i" }
    fun hex(): Int {
        val c = next()
        require(c in '0'..'9' || c in 'a'..'f') { "Invalid hexadecimal digit in header at $i." }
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
                        'u' -> {
                            expect('0')
                            expect('0')
                            val code = hex() * 16 + hex()
                            require(code < 32) { "Unexpected header escape at $i." }
                            result.append(code.toChar())
                        }
                        else -> throw IllegalArgumentException("Unexpected header escape")
                    }
                    part = i
                }
            }
        }
    }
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
