# Contract: HeaderCodec (Internal Utility)

**Package**: `io.jpgmq.internal`  
**Type**: Kotlin object (internal — not public API, but documented for implementation clarity)

## HeaderCodec.kt

```kotlin
package io.jpgmq.internal

/**
 * Serializes and deserializes message headers to/from JSON strings
 * for storage in PostgreSQL JSONB columns.
 *
 * Format: Standard JSON object with string keys and string values.
 * Example: {"key1":"value1","_otel_traceparent":"00-abc-def-01"}
 *
 * Handles:
 *   - Empty maps → null (no JSONB column stored)
 *   - Null/empty JSON string → empty map
 *   - Proper escaping of quotes, backslashes, and control characters in keys/values
 *   - Unicode characters (passed through as-is in UTF-8)
 *
 * Thread safety: Stateless object — all methods are thread-safe.
 *
 * NOT a public API — used internally by ProducerImpl and PartitionFetcher.
 */
internal object HeaderCodec {

    /**
     * Serialize headers map to JSON string for JSONB INSERT.
     *
     * @param headers The headers to serialize. May be empty.
     * @return JSON string representation, or null if headers is empty.
     *         Null signals the caller to use SQL NULL for the JSONB column.
     */
    fun toJson(headers: Map<String, String>): String? = TODO()

    /**
     * Deserialize JSON string from database back to headers map.
     *
     * @param json The JSON string read from the headers JSONB column. May be null.
     * @return Deserialized map. Returns emptyMap() for null/empty input.
     */
    fun fromJson(json: String?): Map<String, String> = TODO()
}
```

---

## JSON Format Specification

```
Input:  mapOf("user-id" to "123", "correlation" to "abc-def")
Output: {"user-id":"123","correlation":"abc-def"}

Input:  mapOf("msg" to "hello \"world\"")
Output: {"msg":"hello \"world\""}

Input:  emptyMap()
Output: null (no JSON string — SQL NULL)

Input:  null (from DB)
Output: emptyMap()
```

## Escaping Rules

Characters that must be escaped in JSON string values:
- `"` → `\"`
- `\` → `\\`
- Control characters (U+0000–U+001F) → `\uXXXX`
- Newline → `\n`, Tab → `\t`, Carriage return → `\r`
