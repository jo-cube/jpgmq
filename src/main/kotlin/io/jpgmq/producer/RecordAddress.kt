package io.jpgmq.producer

/**
 * The durable storage location of a produced record.
 *
 * @property partitionNum Zero-based partition index [0, partitionCount).
 * @property offset Monotonically increasing offset within the partition.
 *                  May have gaps due to rolled-back transactions (by design).
 */
data class RecordAddress(
    val partitionNum: Int,
    val offset: Long
)
