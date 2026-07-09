package io.jpgmq.watermark

import io.jpgmq.IntegrationTestBase
import io.jpgmq.admin.TopicConfig
import io.jpgmq.connection.ConnectionManager
import io.jpgmq.internal.Naming
import io.jpgmq.producer.Producer
import io.jpgmq.producer.ProducerRecord
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test

@Tag("integration")
class WatermarkTrackerIntegrationTest : IntegrationTestBase() {

    private lateinit var producer: Producer
    private lateinit var watermarkTracker: WatermarkTracker
    private lateinit var watermarkConnectionManager: ConnectionManager

    @BeforeEach
    fun setUpProducerAndWatermark() {
        producer = client.producer()
        watermarkConnectionManager = ConnectionManager(dataSource)
        watermarkTracker = WatermarkTracker(watermarkConnectionManager)
    }

    @AfterEach
    fun tearDownProducer() {
        producer.close()
        watermarkConnectionManager.close()
    }

    // ─── T023: Cross-session visibility — inflight blocks watermark ──────────────

    @Test
    fun `watermark excludes uncommitted inflight offsets from another session`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Produce one record normally so watermark has an initial value
        val record1 = ProducerRecord(key = "k1".toByteArray(), value = "v1".toByteArray())
        val addr1 = producer.produce(topicName, record1)

        // Open a separate connection and simulate an in-flight produce:
        // Insert inflight marker manually (as if a producer's transaction is still open)
        val inflightOffset: Long
        val simulatedConn = dataSource.connection
        try {
            val seqName = Naming.offsetSequence(topicName, 0)
            simulatedConn.prepareStatement("SELECT nextval('$seqName')").use { stmt ->
                stmt.executeQuery().use { rs ->
                    rs.next()
                    inflightOffset = rs.getLong(1)
                }
            }
            // Insert inflight marker (auto-commit, immediately visible)
            simulatedConn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id)
                   VALUES (?, ?, ?, ?)"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, 0)
                stmt.setLong(3, inflightOffset)
                stmt.setString(4, "simulated-producer")
                stmt.executeUpdate()
            }

            // Query watermark from a different connection
            dataSource.connection.use { queryConn ->
                val watermark = watermarkTracker.safeWatermark(queryConn, topicName, 0)
                assertTrue(
                    watermark < inflightOffset,
                    "Watermark ($watermark) must be < inflight offset ($inflightOffset)"
                )
                assertEquals(
                    inflightOffset - 1, watermark,
                    "Watermark should be MIN(inflight) - 1"
                )
            }
        } finally {
            // Cleanup: remove the simulated inflight
            simulatedConn.prepareStatement(
                """DELETE FROM pgmq_inflight_offsets WHERE topic_name = ? AND producer_id = ?"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setString(2, "simulated-producer")
                stmt.executeUpdate()
            }
            simulatedConn.close()
        }
    }

    // ─── T024: After commit, watermark advances to cover new offset ──────────────

    @Test
    fun `watermark advances after producer commits and inflight is deleted`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Produce record — after commit, inflight is gone
        val record = ProducerRecord(key = "k".toByteArray(), value = "v".toByteArray())
        val address = producer.produce(topicName, record)

        // Query watermark — should cover the committed offset
        dataSource.connection.use { conn ->
            val watermark = watermarkTracker.safeWatermark(conn, topicName, 0)
            assertTrue(
                watermark >= address.offset,
                "Watermark ($watermark) must be >= committed offset (${address.offset})"
            )
        }
    }

    // ─── T025: Stale inflight on rollback blocks watermark ──────────────────────

    @Test
    fun `stale inflight marker from rolled-back producer blocks watermark`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Produce one record normally first
        val record1 = ProducerRecord(key = "k1".toByteArray(), value = "v1".toByteArray())
        producer.produce(topicName, record1)

        // Simulate a producer that gets an offset, inserts inflight, then "crashes"
        // (inflight remains, record never inserted)
        val staleOffset = dataSource.connection.use { conn ->
            val seqName = Naming.offsetSequence(topicName, 0)
            val offset = conn.prepareStatement("SELECT nextval('$seqName')").use { stmt ->
                stmt.executeQuery().use { rs ->
                    rs.next()
                    rs.getLong(1)
                }
            }
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id)
                   VALUES (?, ?, ?, ?)"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setInt(2, 0)
                stmt.setLong(3, offset)
                stmt.setString(4, "crashed-producer")
                stmt.executeUpdate()
            }
            offset
        }

        // The stale inflight should block watermark advancement
        dataSource.connection.use { conn ->
            val watermark = watermarkTracker.safeWatermark(conn, topicName, 0)
            assertTrue(
                watermark < staleOffset,
                "Stale inflight at $staleOffset must block watermark ($watermark)"
            )
            assertEquals(staleOffset - 1, watermark)
        }

        // Cleanup
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """DELETE FROM pgmq_inflight_offsets WHERE topic_name = ? AND producer_id = ?"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.setString(2, "crashed-producer")
                stmt.executeUpdate()
            }
        }
        Unit
    }

    // ─── T026: No inflight — watermark equals latest allocated offset ────────────

    @Test
    fun `watermark accounts for unused sequence is_called state`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        val seqName = Naming.offsetSequence(topicName, 0)
        val expectedWatermark = dataSource.connection.use { conn ->
            conn.prepareStatement("SELECT last_value, is_called FROM \"$seqName\"").use { stmt ->
                stmt.executeQuery().use { rs ->
                    rs.next()
                    val lastValue = rs.getLong("last_value")
                    val isCalled = rs.getBoolean("is_called")
                    if (isCalled) lastValue else lastValue - 1
                }
            }
        }

        dataSource.connection.use { conn ->
            val watermark = watermarkTracker.safeWatermark(conn, topicName, 0)
            assertEquals(expectedWatermark, watermark)
        }
    }

    @Test
    fun `watermark equals sequence last_value when no inflight offsets exist`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Produce a few records (all committed, no inflights remaining)
        for (i in 1..5) {
            producer.produce(topicName, ProducerRecord(key = "k$i".toByteArray(), value = "v$i".toByteArray()))
        }

        // Query sequence last_value
        val seqName = Naming.offsetSequence(topicName, 0)
        val expectedWatermark: Long
        dataSource.connection.use { conn ->
            conn.prepareStatement("SELECT last_value FROM \"$seqName\"").use { stmt ->
                stmt.executeQuery().use { rs ->
                    rs.next()
                    expectedWatermark = rs.getLong(1)
                }
            }
        }

        // Watermark should equal last_value
        dataSource.connection.use { conn ->
            val watermark = watermarkTracker.safeWatermark(conn, topicName, 0)
            assertEquals(
                expectedWatermark, watermark,
                "Watermark must equal sequence last_value when no inflights exist"
            )
        }
    }

    // ─── T027: Concurrent producers — watermark reflects lowest uncommitted ─────

    @Test
    fun `concurrent producers get non-overlapping offsets and watermark reflects lowest inflight`() = runBlocking {
        val topicName = uniqueTopic()
        client.admin.createTopic(TopicConfig(topicName = topicName, partitionCount = 1))

        // Simulate two concurrent inflight producers with different offsets
        val seqName = Naming.offsetSequence(topicName, 0)
        val offsets = dataSource.connection.use { conn ->
            val o1 = conn.prepareStatement("SELECT nextval('$seqName')").use { stmt ->
                stmt.executeQuery().use { rs -> rs.next(); rs.getLong(1) }
            }
            val o2 = conn.prepareStatement("SELECT nextval('$seqName')").use { stmt ->
                stmt.executeQuery().use { rs -> rs.next(); rs.getLong(1) }
            }
            Pair(o1, o2)
        }
        val offset1 = offsets.first
        val offset2 = offsets.second

        // Offsets must be non-overlapping
        assertNotEquals(offset1, offset2, "Concurrent nextval calls must produce different offsets")

        val lowerOffset = minOf(offset1, offset2)
        val higherOffset = maxOf(offset1, offset2)

        // Insert inflight markers for both
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id)
                   VALUES (?, ?, ?, ?)"""
            ).use { stmt ->
                stmt.setString(1, topicName); stmt.setInt(2, 0)
                stmt.setLong(3, offset1); stmt.setString(4, "producer-A")
                stmt.executeUpdate()
            }
            conn.prepareStatement(
                """INSERT INTO pgmq_inflight_offsets (topic_name, partition_num, "offset", producer_id)
                   VALUES (?, ?, ?, ?)"""
            ).use { stmt ->
                stmt.setString(1, topicName); stmt.setInt(2, 0)
                stmt.setLong(3, offset2); stmt.setString(4, "producer-B")
                stmt.executeUpdate()
            }
        }

        // Watermark must reflect the LOWEST inflight (conservative)
        dataSource.connection.use { conn ->
            val watermark = watermarkTracker.safeWatermark(conn, topicName, 0)
            assertEquals(
                lowerOffset - 1, watermark,
                "Watermark must be MIN(inflight) - 1 = ${lowerOffset - 1}, was $watermark"
            )
        }

        // Remove the lower inflight (simulate first producer committing)
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """DELETE FROM pgmq_inflight_offsets WHERE topic_name = ? AND "offset" = ?"""
            ).use { stmt ->
                stmt.setString(1, topicName); stmt.setLong(2, lowerOffset)
                stmt.executeUpdate()
            }
        }

        // Watermark should now advance to higherOffset - 1
        dataSource.connection.use { conn ->
            val watermark = watermarkTracker.safeWatermark(conn, topicName, 0)
            assertEquals(
                higherOffset - 1, watermark,
                "After lower producer commits, watermark advances to ${higherOffset - 1}"
            )
        }

        // Cleanup
        dataSource.connection.use { conn ->
            conn.prepareStatement(
                """DELETE FROM pgmq_inflight_offsets WHERE topic_name = ?"""
            ).use { stmt ->
                stmt.setString(1, topicName)
                stmt.executeUpdate()
            }
        }
        Unit
    }
}
