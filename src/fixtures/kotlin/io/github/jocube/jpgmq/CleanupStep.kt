package io.github.jocube.jpgmq

import java.time.Duration
import javax.sql.DataSource

// Tests and benchmarks can drive exactly one explicit pass without starting a worker.
internal fun maintain(
    source: DataSource,
    after: Long = 0,
    requestTimeout: Duration = DEFAULT_REQUEST_TIMEOUT,
): Long? = cleanupPass(source, after, requestTimeout, maxOf(1, requestTimeout.requestMillis() / 4)).id
