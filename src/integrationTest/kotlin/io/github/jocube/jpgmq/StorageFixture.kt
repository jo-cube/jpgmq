package io.github.jocube.jpgmq

import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Timeout
import java.sql.Connection
import java.util.concurrent.TimeUnit

@Timeout(35)
internal abstract class StorageFixture {
    open val policy = CleanupPolicy.DELETE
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
