package io.github.jocube.jpgmq

import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.SupervisorJob
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import java.lang.reflect.Proxy
import java.time.Duration
import javax.sql.DataSource

class ConsumerConfigurationTest {
    @Test
    fun `invalid processing deadlines allocate neither connections nor lifecycle jobs`() {
        val parent = SupervisorJob()
        val scope = CoroutineScope(parent)
        val source = Proxy.newProxyInstance(DataSource::class.java.classLoader, arrayOf(DataSource::class.java)) { _, _, _ ->
            error("Invalid configuration must not borrow a connection")
        } as DataSource
        val topic = Topic(1, TopicConfig("state", 1, compacted = true))
        val group = GroupConfig("workers")
        try {
            for (timeout in listOf(Duration.ZERO, Duration.ofNanos(1), Duration.ofMillis(-1), Duration.ofNanos(Long.MAX_VALUE).plusNanos(1))) {
                assertThrows(IllegalArgumentException::class.java) { Consumer(source, topic, group, scope, timeout) }
                assertTrue(parent.children.none(), "Failed construction retained a lifecycle job")
                assertThrows(IllegalArgumentException::class.java) { Consumer.bootstrap(source, topic, group, scope, timeout) }
                assertTrue(parent.children.none(), "Failed bootstrap construction retained a lifecycle job")
                assertThrows(IllegalArgumentException::class.java) { Consumer.resumeBootstrap(source, topic, group, scope, timeout) }
                assertTrue(parent.children.none(), "Failed resume construction retained a lifecycle job")
            }
        } finally { parent.cancel() }
    }
}
