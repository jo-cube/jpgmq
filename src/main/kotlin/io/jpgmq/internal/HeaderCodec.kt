package io.jpgmq.internal

/**
 * Serializes and deserializes message headers to/from JSON strings
 * for storage in PostgreSQL JSONB columns.
 *
 * Only supports flat String→String maps. Not a general-purpose JSON parser —
 * nested objects, arrays, and non-string values are not handled.
 *
 * Format: Standard JSON object with string keys and string values.
 * Example: {"key1":"value1","_otel_traceparent":"00-abc-def-01"}
 *
 * Handles:
 *   - Empty maps -> null (no JSONB column stored)
 *   - Null/empty JSON string -> empty map
 *   - Proper escaping of quotes, backslashes, and control characters in keys/values
 *   - Unicode characters (passed through as-is in UTF-8)
 *
 * Thread safety: Stateless object -- all methods are thread-safe.
 *
 * NOT a public API -- used internally by ProducerImpl and PartitionFetcher.
 */
internal object HeaderCodec {

    /**
     * Serialize headers map to JSON string for JSONB INSERT.
     *
     * @param headers The headers to serialize. May be empty.
     * @return JSON string representation, or null if headers is empty.
     *         Null signals the caller to use SQL NULL for the JSONB column.
     */
    fun toJson(headers: Map<String, String>): String? {
        if (headers.isEmpty()) return null
        val sb = StringBuilder()
        sb.append('{')
        var first = true
        for ((key, value) in headers) {
            if (!first) sb.append(',')
            first = false
            sb.append('"')
            escapeJsonString(key, sb)
            sb.append("\":\"")
            escapeJsonString(value, sb)
            sb.append('"')
        }
        sb.append('}')
        return sb.toString()
    }

    /**
     * Deserialize JSON string from database back to headers map.
     *
     * @param json The JSON string read from the headers JSONB column. May be null.
     * @return Deserialized map. Returns emptyMap() for null/empty input.
     */
    fun fromJson(json: String?): Map<String, String> {
        if (json.isNullOrEmpty()) return emptyMap()

        val result = mutableMapOf<String, String>()
        var i = 0

        // Skip opening '{'
        i = skipWhitespace(json, i)
        if (i >= json.length || json[i] != '{') return emptyMap()
        i++

        while (i < json.length) {
            i = skipWhitespace(json, i)
            if (i >= json.length) break
            if (json[i] == '}') break

            // Skip comma between entries
            if (json[i] == ',') {
                i++
                i = skipWhitespace(json, i)
            }

            // Parse key
            if (json[i] != '"') break
            val (key, keyEnd) = parseJsonString(json, i)
            i = keyEnd

            // Skip colon
            i = skipWhitespace(json, i)
            if (i >= json.length || json[i] != ':') break
            i++
            i = skipWhitespace(json, i)

            // Parse value
            if (i >= json.length || json[i] != '"') break
            val (value, valueEnd) = parseJsonString(json, i)
            i = valueEnd

            result[key] = value
        }

        return result
    }

    private fun escapeJsonString(s: String, sb: StringBuilder) {
        for (ch in s) {
            when (ch) {
                '"' -> sb.append("\\\"")
                '\\' -> sb.append("\\\\")
                '\n' -> sb.append("\\n")
                '\r' -> sb.append("\\r")
                '\t' -> sb.append("\\t")
                '\b' -> sb.append("\\b")
                '\u000C' -> sb.append("\\f")
                else -> {
                    if (ch.code in 0x00..0x1F) {
                        sb.append("\\u")
                        sb.append(ch.code.toString(16).padStart(4, '0'))
                    } else {
                        sb.append(ch)
                    }
                }
            }
        }
    }

    private fun parseJsonString(json: String, startIndex: Int): Pair<String, Int> {
        val sb = StringBuilder()
        var i = startIndex + 1 // Skip opening quote

        while (i < json.length) {
            val ch = json[i]
            if (ch == '"') {
                return sb.toString() to (i + 1)
            }
            if (ch == '\\') {
                i++
                if (i >= json.length) break
                when (json[i]) {
                    '"' -> sb.append('"')
                    '\\' -> sb.append('\\')
                    '/' -> sb.append('/')
                    'n' -> sb.append('\n')
                    'r' -> sb.append('\r')
                    't' -> sb.append('\t')
                    'b' -> sb.append('\b')
                    'f' -> sb.append('\u000C')
                    'u' -> {
                        if (i + 4 < json.length) {
                            val hex = json.substring(i + 1, i + 5)
                            sb.append(hex.toInt(16).toChar())
                            i += 4
                        }
                    }
                }
            } else {
                sb.append(ch)
            }
            i++
        }

        return sb.toString() to i
    }

    private fun skipWhitespace(json: String, startIndex: Int): Int {
        var i = startIndex
        while (i < json.length && json[i].isWhitespace()) i++
        return i
    }
}
