package io.github.jocube.jpgmq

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

// Kafka's MurmurHash2, with little-endian words and unsigned shifts.
internal fun murmur2(bytes: ByteArray): Int {
    val m = 0x5bd1e995
    var hash = 0x9747b28c.toInt() xor bytes.size
    var i = 0
    fun octet(delta: Int) = bytes[i + delta].toInt() and 255
    while (i + 4 <= bytes.size) {
        var word = octet(0) or (octet(1) shl 8) or (octet(2) shl 16) or (octet(3) shl 24)
        word *= m
        word = (word xor (word ushr 24)) * m
        hash = (hash * m) xor word
        i += 4
    }
    val tail = bytes.size - i
    if (tail >= 3) hash = hash xor (octet(2) shl 16)
    if (tail >= 2) hash = hash xor (octet(1) shl 8)
    if (tail >= 1) hash = (hash xor octet(0)) * m
    hash = (hash xor (hash ushr 13)) * m
    return hash xor (hash ushr 15)
}
