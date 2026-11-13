package io.github.jocube.jpgmq

import java.nio.ByteBuffer
import java.nio.charset.CharacterCodingException
import java.nio.charset.CodingErrorAction
import java.nio.charset.StandardCharsets

private val emptyHeaders = byteArrayOf(1, 0, 0, 0, 0)

internal fun encodeHeaders(headers: List<Header>): ByteArray {
    if (headers.isEmpty()) return emptyHeaders
    val names = headers.map { header ->
        require(StandardCharsets.UTF_8.newEncoder().canEncode(header.name)) { "Header names must be valid UTF-8." }
        header.name.toByteArray(StandardCharsets.UTF_8)
    }
    var size = 5
    headers.forEachIndexed { index, header ->
        size = Math.addExact(size, Math.addExact(8, Math.addExact(names[index].size, header.value.size)))
    }
    return ByteBuffer.allocate(size).apply {
        put(1.toByte())
        putInt(headers.size)
        headers.forEachIndexed { index, header ->
            putInt(names[index].size)
            put(names[index])
            putInt(header.value.size)
            put(header.value)
        }
    }.array()
}

internal fun decodeHeaders(bytes: ByteArray): List<Header> {
    val buffer = ByteBuffer.wrap(bytes)
    require(buffer.remaining() >= 5 && buffer.get().toInt() == 1) { "Invalid header frame version or length." }
    val count = buffer.int
    require(count >= 0 && count <= buffer.remaining() / 8) { "Invalid header count." }
    fun field(): ByteArray {
        require(buffer.remaining() >= 4) { "Missing header field length." }
        val size = buffer.int
        require(size >= 0 && size <= buffer.remaining()) { "Invalid header field length." }
        return ByteArray(size).also(buffer::get)
    }
    val headers = List(count) {
        val name = try {
            StandardCharsets.UTF_8.newDecoder()
                .onMalformedInput(CodingErrorAction.REPORT)
                .onUnmappableCharacter(CodingErrorAction.REPORT)
                .decode(ByteBuffer.wrap(field())).toString()
        } catch (failure: CharacterCodingException) {
            throw IllegalArgumentException("Invalid UTF-8 header name.", failure)
        }
        Header(name, field())
    }
    require(!buffer.hasRemaining()) { "Trailing header frame bytes." }
    return headers
}

// MurmurHash3_x86_32 (Austin Appleby, public domain), seed 0; little-endian blocks.
internal fun murmur3(bytes: ByteArray): Int {
    var hash = 0
    var index = 0
    val blockEnd = bytes.size and -4
    while (index < blockEnd) {
        var block = (bytes[index].toInt() and 255) or
            ((bytes[index + 1].toInt() and 255) shl 8) or
            ((bytes[index + 2].toInt() and 255) shl 16) or
            ((bytes[index + 3].toInt() and 255) shl 24)
        block *= -0x3361d2af
        block = Integer.rotateLeft(block, 15)
        block *= 0x1b873593
        hash = hash xor block
        hash = Integer.rotateLeft(hash, 13) * 5 - 0x19ab949c
        index += 4
    }
    var tail = 0
    for (shift in 0 until bytes.size - index) {
        tail = tail or ((bytes[index + shift].toInt() and 255) shl (shift * 8))
    }
    if (index != bytes.size) {
        tail *= -0x3361d2af
        tail = Integer.rotateLeft(tail, 15)
        tail *= 0x1b873593
        hash = hash xor tail
    }
    hash = hash xor bytes.size
    hash = hash xor (hash ushr 16)
    hash *= -0x7a143595
    hash = hash xor (hash ushr 13)
    hash *= -0x3d4d51cb
    return hash xor (hash ushr 16)
}
