package io.jpgmq.internal

import com.google.common.hash.Hashing
import java.util.concurrent.ThreadLocalRandom

/**
 * Selects a partition for a message based on its key.
 *
 * - Non-null key: Guava Murmur3 (32-bit fixed) hash mod partitionCount
 * - Null key: ThreadLocalRandom (uniform distribution across partitions)
 *
 * Determinism guarantee: same key + same partitionCount = same partition (always).
 */
class PartitionSelector(private val partitionCount: Int) {

    init {
        require(partitionCount > 0) { "partitionCount must be > 0, was: $partitionCount" }
    }

    /**
     * Returns partition number in [0, partitionCount).
     */
    fun select(key: ByteArray?): Int {
        if (key == null) {
            return ThreadLocalRandom.current().nextInt(partitionCount)
        }
        val hash = Hashing.murmur3_32_fixed().hashBytes(key).asInt()
        // Correct for negative modulo: (hash % n + n) % n
        return ((hash % partitionCount) + partitionCount) % partitionCount
    }
}
