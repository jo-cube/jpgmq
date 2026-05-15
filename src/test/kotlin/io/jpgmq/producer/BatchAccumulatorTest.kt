package io.jpgmq.producer

import io.mockk.*
import kotlinx.coroutines.*
import kotlinx.coroutines.channels.ClosedSendChannelException
import kotlinx.coroutines.test.runTest
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import kotlin.time.Duration.Companion.milliseconds
import kotlin.time.Duration.Companion.seconds

class BatchAccumulatorTest {

    private fun record(key: String = "k", value: String = "v") =
        ProducerRecord(key = key.toByteArray(), value = value.toByteArray())

    @Test
    fun `T034 maxBatchSize flush trigger - flush invoked when buffer reaches maxBatchSize`(): Unit = runTest {
        val producer = mockk<Producer>()
        val flushedBatches = mutableListOf<List<ProducerRecord>>()

        coEvery { producer.produceBatch(any(), any()) } coAnswers {
            val batch = secondArg<List<ProducerRecord>>()
            flushedBatches.add(batch)
            batch.map { RecordAddress(0, 1L) }
        }

        val accumulator = BatchAccumulator(
            producer = producer,
            topicName = "test_topic",
            maxBatchSize = 5,
            lingerDuration = 10.seconds, // very long — won't fire
            scope = this
        )

        // Send exactly maxBatchSize records
        repeat(5) { accumulator.send(record(key = "k$it")) }

        // Give drain loop time to flush
        yield()
        delay(50.milliseconds)

        assertEquals(1, flushedBatches.size, "Expected exactly one flush")
        assertEquals(5, flushedBatches[0].size, "Expected batch of 5 records")

        accumulator.close()
    }

    @Test
    fun `T035 lingerDuration flush trigger - flush after linger elapses with partial batch`() = runTest {
        val producer = mockk<Producer>()
        val flushedBatches = mutableListOf<List<ProducerRecord>>()

        coEvery { producer.produceBatch(any(), any()) } coAnswers {
            val batch = secondArg<List<ProducerRecord>>()
            flushedBatches.add(batch)
            batch.map { RecordAddress(0, 1L) }
        }

        val accumulator = BatchAccumulator(
            producer = producer,
            topicName = "test_topic",
            maxBatchSize = 100, // won't trigger by size
            lingerDuration = 50.milliseconds,
            scope = this
        )

        // Send fewer than maxBatchSize
        accumulator.send(record(key = "a"))
        accumulator.send(record(key = "b"))

        // Wait for linger to elapse
        delay(200.milliseconds)

        assertEquals(1, flushedBatches.size, "Expected flush after linger")
        assertEquals(2, flushedBatches[0].size, "Expected 2 records in flushed batch")

        accumulator.close()
    }

    @Test
    fun `T036 close flushes remaining buffered records before returning`(): Unit = runTest {
        val producer = mockk<Producer>()
        val flushedBatches = mutableListOf<List<ProducerRecord>>()

        coEvery { producer.produceBatch(any(), any()) } coAnswers {
            val batch = secondArg<List<ProducerRecord>>()
            flushedBatches.add(batch)
            batch.map { RecordAddress(0, 1L) }
        }

        val accumulator = BatchAccumulator(
            producer = producer,
            topicName = "test_topic",
            maxBatchSize = 100, // won't trigger by size
            lingerDuration = 10.seconds, // won't trigger by time
            scope = this
        )

        // Send 3 records (less than maxBatchSize, linger won't fire)
        accumulator.send(record(key = "x"))
        accumulator.send(record(key = "y"))
        accumulator.send(record(key = "z"))

        // Close — should flush remaining before returning
        accumulator.close()

        assertEquals(1, flushedBatches.size, "Expected one flush on close")
        assertEquals(3, flushedBatches[0].size, "Expected all 3 buffered records flushed")
    }

    @Test
    fun `T037 close waits for in-flight flush to complete before returning`(): Unit = runTest {
        val producer = mockk<Producer>()
        var flushStarted = false
        var flushCompleted = false

        coEvery { producer.produceBatch(any(), any()) } coAnswers {
            flushStarted = true
            delay(200.milliseconds) // Simulate slow flush
            flushCompleted = true
            secondArg<List<ProducerRecord>>().map { RecordAddress(0, 1L) }
        }

        val accumulator = BatchAccumulator(
            producer = producer,
            topicName = "test_topic",
            maxBatchSize = 2,
            lingerDuration = 10.milliseconds,
            scope = this
        )

        // Send enough to trigger a flush
        accumulator.send(record(key = "a"))
        accumulator.send(record(key = "b"))

        // Give drain loop time to start the flush
        yield()
        delay(50.milliseconds)

        // Close — should wait for the in-flight flush
        accumulator.close()

        assertTrue(flushStarted, "Flush should have started")
        assertTrue(flushCompleted, "close() should have waited for flush to complete")
    }

    @Test
    fun `T038 send after close throws ClosedSendChannelException`(): Unit = runTest {
        val producer = mockk<Producer>()
        coEvery { producer.produceBatch(any(), any()) } returns emptyList()

        val accumulator = BatchAccumulator(
            producer = producer,
            topicName = "test_topic",
            maxBatchSize = 100,
            lingerDuration = 10.seconds,
            scope = this
        )

        accumulator.close()

        assertThrows(ClosedSendChannelException::class.java) {
            runBlocking { accumulator.send(record()) }
        }
    }

    @Test
    fun `T039 onError callback invoked with exception and failed batch on flush failure`(): Unit = runTest {
        val producer = mockk<Producer>()
        val errors = mutableListOf<Pair<Throwable, List<ProducerRecord>>>()
        val testException = RuntimeException("flush failed")

        coEvery { producer.produceBatch(any(), any()) } throws testException

        val accumulator = BatchAccumulator(
            producer = producer,
            topicName = "test_topic",
            maxBatchSize = 3,
            lingerDuration = 10.seconds,
            scope = this,
            onError = { ex, batch -> errors.add(ex to batch) }
        )

        // Send enough to trigger flush
        accumulator.send(record(key = "a"))
        accumulator.send(record(key = "b"))
        accumulator.send(record(key = "c"))

        // Give drain loop time to flush
        yield()
        delay(50.milliseconds)

        assertEquals(1, errors.size, "Expected onError called once")
        assertSame(testException, errors[0].first, "Expected the thrown exception")
        assertEquals(3, errors[0].second.size, "Expected all 3 records in failed batch")

        accumulator.close()
    }
}
