package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Timeout
import java.sql.Connection
import java.util.concurrent.TimeUnit

@Timeout(35)
internal abstract class StorageFixture {
    open val policy = CleanupPolicy.DELETE
    open val multiple = false
    // A second history with the same partition numbers but no surviving
    // value. Poll still has to cross its prefix and fence it independently.
    private val companionTopic by lazy {
        val state = create(TopicConfig("companion", 4) { cleanupPolicy = CleanupPolicy.COMPACT })
        val key = generateSequence(0) { it + 1 }.map { "other-$it".toByteArray() }.first { murmur2(it) and 3 == 0 }
        Publisher(source).use { p ->
            p.publish(listOf(PublishRecord(state, byteArrayOf(42), key), PublishRecord(state, null, key)))
        }
        db.execute("""
            UPDATE jpgmq.floors SET compacted_to=2,forgotten_to=2 WHERE topic_id=${state.id} AND partition_id=0;
            UPDATE jpgmq.topics SET next_run='infinity' WHERE id=${state.id}
        """)
        state
    }
    val subscription get() = if (multiple) listOf(topic, companionTopic).sortedBy { it.id } else listOf(topic)
    val db = TestDatabase()
    val source = db.dataSource()
    lateinit var topic: Topic

    @BeforeEach fun initialize() {
        Jpgmq.initialize(source)
        topic = create(TopicConfig("events", 4) { cleanupPolicy = policy })
    }

    @AfterEach fun cleanup() = db.close()

    fun create(config: TopicConfig): Topic = source.connection.use {
        it.autoCommit = false
        Jpgmq.createTopic(it, config).also { _ -> it.commit() }
    }

    fun scalar(sql: String): String = db.query(sql).single()

    fun waitForBlocker(connection: Connection) {
        val pid = connection.createStatement().use { it.executeQuery("SELECT pg_backend_pid()").use { r -> r.next(); r.getInt(1) } }
        eventually {
            scalar("SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND $pid=ANY(pg_blocking_pids(pid))") != "0"
        }
    }
}

internal fun eventually(test: () -> Boolean) {
    val end = System.nanoTime() + TimeUnit.SECONDS.toNanos(6)
    while (!test()) {
        check(System.nanoTime() < end) { "Gate not reached" }
        Thread.yield()
    }
}
