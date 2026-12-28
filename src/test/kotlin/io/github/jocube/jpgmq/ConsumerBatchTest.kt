package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test

internal class ConsumerBatchTest {
    @Test fun `list equality does not depend on the delivery token`() {
        val records = emptyList<ConsumerRecord>()
        val a = ConsumerBatch(records, Any(), emptyMap())
        val b = ConsumerBatch(records, Any(), emptyMap())
        assertEquals(records, a)
        assertEquals(a, records)
        assertEquals(a, b)
        assertEquals(records.hashCode(), a.hashCode())
    }
}
