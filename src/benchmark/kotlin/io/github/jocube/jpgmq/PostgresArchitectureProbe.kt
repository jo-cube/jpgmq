package io.github.jocube.jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.concurrent.CyclicBarrier
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

// Investigation only: tiny populated windows, bounded lock overlap, and fixture-only UNLOGGED DDL.
// Never run against an application database; BenchmarkDatabase owns and removes this fixture.
internal object PostgresArchitectureProbe {
    private val directory = Path.of("build/benchmarks/architecture")
    private val b = DeliveryBenchmark

    fun run(args: List<String>) {
        require(args.isEmpty() || args.singleOrNull() in listOf("locks", "memory-candidates", "pruning")) { "Use architecture [locks|memory-candidates|pruning]." }
        Files.createDirectories(directory)
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource = database.source
                maximumPoolSize = 12; minimumIdle = 2
                connectionTimeout = 3000; validationTimeout = 1000
                maxLifetime = 0; keepaliveTime = 0
            }).use { pool ->
                Jpgmq.initialize(pool)
                val settings = listOf("server_version", "fsync", "synchronous_commit", "full_page_writes", "shared_buffers")
                    .associateWith { b.scalar(pool, "SHOW $it") }
                check(settings.filterKeys { it in listOf("fsync", "synchronous_commit", "full_page_writes") }.values.all { it == "on" })
                check(b.scalar(pool, "SELECT rolsuper::text FROM pg_roles WHERE rolname=current_user") == "false")
                if (args == listOf("pruning")) {
                    val topic = transaction(pool) { Jpgmq.createTopic(it, TopicConfig("pruning", 2)) }
                    val results = windows(pool, topic)
                    Files.writeString(directory.resolve("pruning.json"), b.json(results) + "\n")
                    println("PRUNING " + b.json(results))
                    return
                }
                if (args == listOf("memory-candidates")) {
                    val results = memoryCandidates(pool)
                    Files.writeString(directory.resolve("memory-candidates.json"), b.json(results) + "\n")
                    println("MEMORY_CANDIDATES " + b.json(results))
                    return
                }
                if (args == listOf("locks")) {
                    val topic = transaction(pool) { Jpgmq.createTopic(it, TopicConfig("locking", 8)) }
                    val results = mapOf("overlap" to listOf(lockOverlap(pool, topic, 1, false), lockOverlap(pool, topic, 8, false), lockOverlap(pool, topic, 8, true)),
                        "publisher" to publisherLocks(pool, topic))
                    Files.writeString(directory.resolve("locks.json"), b.json(results) + "\n")
                    println("LOCKS " + b.json(results))
                    return
                }
                val wal = lsn(pool)
                val began = System.nanoTime()
                val windows = listOf(false, true).associate { compacted ->
                    val topic = transaction(pool) { Jpgmq.createTopic(it, TopicConfig("windows-$compacted", 2, compacted, retention = if (compacted) null else Duration.ofMillis(1), compactionLag = if (compacted) Duration.ofMillis(1) else Duration.ZERO, tombstoneRetention = if (compacted) Duration.ofMillis(1) else null)) }
                    compacted.toString() to windows(pool, topic)
                }
                val topic = transaction(pool) { Jpgmq.createTopic(it, TopicConfig("locking", 8)) }
                val locks = mutableListOf(lockOverlap(pool, topic, 1, false), lockOverlap(pool, topic, 8, false))
                // Compare the alternative only after observing actual MultiXact creation.
                if ((locks.last()["mxids"] as Long) > 0) locks.add(lockOverlap(pool, topic, 8, true))
                val candidates = candidates(pool)
                val results = mapOf("settings" to settings, "windows" to windows, "locks" to locks, "candidates" to candidates,
                    "wal_bytes" to wal(pool, wal), "seconds" to (System.nanoTime() - began) / 1e9,
                    "peak_connections_bound" to 12, "medium" to "caller-selected Compose storage; record separately")
                check(wal(pool, wal) < 512L * 1024 * 1024) { "Probe WAL budget exceeded." }
                Files.writeString(directory.resolve("results.json"), b.json(results) + "\n")
                check(pool.hikariPoolMXBean.activeConnections == 0)
                println("ARCHITECTURE " + b.json(results))
            }
        }
    }

    private fun windows(source: DataSource, topic: Topic): List<Map<String, Any?>> {
        val publisher = Publisher(source, topic)
        val samples = mutableListOf<Map<String, Any?>>()
        var count = 0
        for (target in listOf(1, 16, 64, 256)) {
            val ddl = mutableListOf<Double>()
            while (count < target) {
                if (count > 0) {
                    val start = System.nanoTime()
                    transaction(source) { StorageWindows.provision(it, topic, count.toLong()) }
                    transaction(source) { StorageWindows.activate(it, topic, count.toLong()) }
                    ddl.add((System.nanoTime() - start) / 1e6)
                }
                publisher.publish(List(16) { n ->
                    PublishRecord(ByteArray(256) { 1 }, byteArrayOf(n.toByte()), partition = n % 2)
                })
                count++
            }
            source.connection.use { connection ->
                connection.createStatement().use { it.execute("ANALYZE jpgmq.topic_${topic.id}") }
                val offset = (target - 1L) * 8
                val sql = unprunedReadSql(topic.id, topic.config.compacted)
                val modes = listOf("auto", "force_generic_plan").associateWith { mode ->
                    connection.createStatement().use { it.execute("SET plan_cache_mode=$mode") }
                    val times = connection.prepareStatement(sql).use { statement ->
                        bindRead(statement, offset)
                        repeat(8) { consume(statement, offset) }
                        List(24) {
                            val start = System.nanoTime(); consume(statement, offset)
                            (System.nanoTime() - start) / 1e6
                        }
                    }
                    connection.prepareStatement("EXPLAIN (ANALYZE, BUFFERS, TIMING OFF, FORMAT JSON) $sql").use { statement ->
                        bindRead(statement, offset)
                        statement.executeQuery().use { rows ->
                            check(rows.next())
                            Files.writeString(directory.resolve("plan-${topic.config.compacted}-$target-$mode.json"), rows.getString(1))
                        }
                    }
                    summary(times)
                }
                val prepared = query(connection, "SELECT name,generic_plans,custom_plans FROM pg_prepared_statements WHERE statement LIKE 'WITH %' ORDER BY name")
                val locks = connection.createStatement().use { s -> s.executeQuery("SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass").use { r -> r.next(); r.getInt(1) } }
                samples.add(mapOf("children" to locks, "modes_ms" to modes, "provision_activate_ms" to summary(ddl), "prepared" to prepared))
                if (target == 256 && !topic.config.compacted) {
                    // Query-only hypotheses, not changes to the library read protocol.
                    // The scalar boundary shares the record statement snapshot; no cached window hint.
                    val bound = """
                        AND window_id >= (SELECT coalesce(min(e.window_id),t.active_window)
                            FROM jpgmq.topics t LEFT JOIN jpgmq.window_partition_ends e
                            ON e.topic_id=t.id AND e.partition_id=0 AND e.next_offset>$offset
                            WHERE t.id=${topic.id} GROUP BY t.active_window)
                    """.trimIndent()
                    val bounded = sql.replace("WHERE partition_id = ? AND record_offset >= ?", "WHERE partition_id = ? AND record_offset >= ? $bound")
                    val lateral = sql.replace("AND window_id = s.window_id", "AND window_id = s.window_id OFFSET 0")
                    val both = bounded.replace("AND window_id = s.window_id", "AND window_id = s.window_id OFFSET 0")
                    // Isolate planning-time pruning; a production change must supply a safe bound
                    // for arbitrary cursors, never assume that the current active window suffices.
                    val direct = lateral.replace("WHERE partition_id = ? AND record_offset >= ?", "WHERE partition_id = ? AND record_offset >= ? AND window_id>=${target-1}")
                    for ((name, candidate) in mapOf("window-bound" to bounded, "lateral" to lateral, "both" to both, "direct-bound" to direct)) {
                        connection.prepareStatement(candidate).use { statement ->
                            bindRead(statement, offset); repeat(8) { consume(statement, offset) }
                            val times = List(24) { val start = System.nanoTime(); consume(statement, offset); (System.nanoTime() - start) / 1e6 }
                            samples.add(mapOf("prototype" to name, "read_ms" to summary(times)))
                        }
                        connection.prepareStatement("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF,FORMAT JSON) $candidate").use { statement ->
                            bindRead(statement, offset)
                            statement.executeQuery().use { rows -> check(rows.next()); Files.writeString(directory.resolve("prototype-$name.json"), rows.getString(1)) }
                        }
                    }
                }
            }
        }
        // Same named pgJDBC statement before/after real ATTACH: no altered result columns.
        source.connection.use { connection ->
            val sql = unprunedReadSql(topic.id, topic.config.compacted)
            connection.createStatement().use { it.execute("SET plan_cache_mode=force_generic_plan") }
            connection.prepareStatement(sql).use { statement ->
                val offset = (count - 1L) * 8
                bindRead(statement, offset)
                repeat(8) { consume(statement, offset) }
                val before = query(connection, "SELECT name,generic_plans,custom_plans FROM pg_prepared_statements WHERE statement LIKE 'WITH %' ORDER BY name")
                transaction(source) { StorageWindows.provision(it, topic, count.toLong()) }
                val start = System.nanoTime(); consume(statement, offset)
                val first = (System.nanoTime() - start) / 1e6
                val warm = List(24) { val time = System.nanoTime(); consume(statement, offset); (System.nanoTime() - time) / 1e6 }
                val after = query(connection, "SELECT name,generic_plans,custom_plans FROM pg_prepared_statements WHERE statement LIKE 'WITH %' ORDER BY name")
                samples.add(mapOf("after_attach_children" to count + 1, "first_ms" to first, "warm_ms" to summary(warm), "prepared_before" to before, "prepared_after" to after))
            }
        }
        return samples
    }

    private fun bindRead(statement: PreparedStatement, offset: Long) {
        statement.queryTimeout = 10
        statement.setInt(1, 0); statement.setLong(2, offset); statement.setInt(3, 8)
        statement.setInt(4, 0); statement.setLong(5, 1048576); statement.setBoolean(6, true)
    }

    private fun consume(statement: PreparedStatement, offset: Long) {
        statement.executeQuery().use { rows ->
            var n = 0
            while (rows.next()) { check(rows.getLong(1) == offset + n); rows.getBytes(3); n++ }
            check(n == 8)
        }
    }

    private fun lockOverlap(source: DataSource, topic: Topic, workers: Int, advisory: Boolean): Map<String, Any?> {
        val rounds = 100
        val before = mxid(source); val slruBefore = slru(source); val head = lsn(source)
        val executor = Executors.newFixedThreadPool(workers)
        val acquired = CyclicBarrier(workers + 1)
        val release = CyclicBarrier(workers + 1)
        val start = System.nanoTime()
        var members: List<Map<String, String?>> = emptyList()
        try {
            val futures = List(workers) {
                executor.submit {
                    source.connection.use { connection ->
                        connection.autoCommit = false
                        repeat(rounds) {
                            val sql = if (advisory) "SELECT pg_advisory_xact_lock_shared(1783000000,1),active_window FROM jpgmq.topics WHERE id=${topic.id}"
                                else "SELECT active_window FROM jpgmq.topics WHERE id=${topic.id} FOR SHARE"
                            connection.createStatement().use { statement -> statement.executeQuery(sql).close() }
                            acquired.await(10, TimeUnit.SECONDS); release.await(10, TimeUnit.SECONDS)
                            connection.commit()
                        }
                    }
                }
            }
            repeat(rounds) { round ->
                acquired.await(10, TimeUnit.SECONDS)
                if (!advisory && workers > 1 && round == 0) source.connection.use { connection ->
                    members = query(connection, "SELECT m.* FROM jpgmq.topics t CROSS JOIN LATERAL pg_get_multixact_members(t.xmax) m WHERE t.id=${topic.id}")
                }
                release.await(10, TimeUnit.SECONDS)
            }
            futures.forEach { it.get(20, TimeUnit.SECONDS) }
        } finally { executor.shutdownNow(); check(executor.awaitTermination(10, TimeUnit.SECONDS)) }
        val seconds = (System.nanoTime() - start) / 1e9
        flushStats(source)
        val slruAfter = slru(source)
        val age = b.scalar(source, "SELECT mxid_age(relminmxid) FROM pg_class WHERE oid='jpgmq.topics'::regclass")
        return mapOf("advisory" to advisory, "workers" to workers, "transactions" to rounds * workers, "seconds" to seconds,
            "mxids" to mxid(source) - before, "members_first_overlap" to members, "topic_mxid_age" to age,
            "wal_bytes" to wal(source, head), "slru_before" to slruBefore, "slru_after" to slruAfter)
    }

    private fun publisherLocks(source: DataSource, topic: Topic): Map<String, Any?> {
        val counted = DeliveryBenchmark.CountedSource(source)
        val workers = 8; val batches = 64; val records = 32
        val before = mxid(source); val head = lsn(source); val slruBefore = slru(source)
        val executor = Executors.newFixedThreadPool(workers)
        val start = System.nanoTime()
        try {
            val barrier = CyclicBarrier(workers)
            List(workers) { partition -> executor.submit {
                val publisher = Publisher(counted, topic)
                val input = List(records) { PublishRecord(ByteArray(256) { 1 }, partition = partition) }
                repeat(batches) { batch ->
                    barrier.await(10, TimeUnit.SECONDS)
                    val results = publisher.publish(input)
                    check(results.map { it.offset } == List(records) { batch.toLong() * records + it })
                }
            } }.forEach { it.get(30, TimeUnit.SECONDS) }
        } finally { executor.shutdownNow(); check(executor.awaitTermination(10, TimeUnit.SECONDS)) }
        val seconds = (System.nanoTime() - start) / 1e9
        flushStats(source)
        val relation = """SELECT mxid_age(c.relminmxid) AS mxid_age,s.n_live_tup,s.n_dead_tup,s.vacuum_count,s.autovacuum_count
            FROM pg_class c JOIN pg_stat_user_tables s ON s.relid=c.oid WHERE c.oid='jpgmq.topics'::regclass"""
        val age = source.connection.use { query(it, relation) }
        source.connection.use { c -> c.createStatement().use { it.execute("VACUUM (FREEZE,ANALYZE) jpgmq.topics") } }
        return mapOf("workers" to workers, "batches" to batches * workers, "records" to workers * batches * records,
            "seconds" to seconds, "mxids" to mxid(source) - before, "wal_bytes" to wal(source, head),
            "stages" to counted.timingSummary(), "slru_before" to slruBefore, "slru_after" to slru(source),
            "topic_before_vacuum" to age, "topic_after_vacuum" to source.connection.use { query(it, relation) })
    }

    private fun flushStats(source: DataSource) {
        // Pin every pool connection so each backend flushes its own cumulative counters.
        val connections = mutableListOf<Connection>()
        try {
            repeat(12) { connections.add(source.connection) }
            connections.forEach { c -> c.createStatement().use { it.execute("SELECT pg_stat_force_next_flush()") } }
        }
        finally { connections.forEach(Connection::close) }
    }

    private fun candidates(source: DataSource): Map<String, Any?> {
        val topic = transaction(source) { Jpgmq.createTopic(it, TopicConfig("candidates", 1, true, compactionLag = Duration.ofMillis(1), tombstoneRetention = Duration.ofMillis(1))) }
        val counted = DeliveryBenchmark.CountedSource(source)
        val publisher = Publisher(source, topic)
        val records = List(4096) { n -> PublishRecord(ByteArray(256) { 2 }, byteArrayOf((n / 256).toByte(), n.toByte()), partition = 0) }
        val waves = mutableListOf<Map<String, Any?>>()
        for (wave in 0..5) {
            val unlogged = wave % 2 == 1
            source.connection.use { connection -> connection.createStatement().use {
                it.execute("ALTER TABLE jpgmq.compaction_candidates SET ${if (unlogged) "UNLOGGED" else "LOGGED"}")
            } }
            publisher.publish(records)
            transaction(source) { StorageWindows.provision(it, topic, wave + 1L) }
            transaction(source) { StorageWindows.activate(it, topic, wave + 1L) }
            source.connection.use { connection -> connection.createStatement().use {
                // Deterministic age eligibility, not a sleep or a production setting.
                it.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE topic_id=${topic.id} AND state='sealed'")
            } }
            counted.clearTimings()
            val before = lsn(source); val commits = counted.commits.get(); val statements = counted.statements.get()
            val start = System.nanoTime()
            val job = checkNotNull(Compaction.prepare(counted, topic))
            val prepared = (System.nanoTime() - start) / 1e6; val preparedWal = wal(source, before)
            val ready = lsn(source); val publication = System.nanoTime()
            check(transaction(counted) { Compaction.publish(it, topic, job) })
            waves.add(mapOf("wave" to wave, "unlogged" to unlogged, "prepare_ms" to prepared,
                "publish_ms" to (System.nanoTime() - publication) / 1e6, "wal_prepare" to preparedWal,
                "wal_publish" to wal(source, ready), "source_records" to job.sourceRecords, "keys" to job.keys,
                "statements" to counted.statements.get() - statements, "commits" to counted.commits.get() - commits, "stages" to counted.timingSummary()))
            check(!transaction(source) { Compaction.publish(it, topic, job) }) // Ambiguous-response retry identity.
        }
        // Fault injection: exactly the missing candidate contents that crash/failover would leave.
        publisher.publish(records)
        transaction(source) { StorageWindows.provision(it, topic, 7) }
        transaction(source) { StorageWindows.activate(it, topic, 7) }
        source.connection.use { c -> c.createStatement().use { it.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE topic_id=${topic.id} AND state='sealed'") } }
        val pending = checkNotNull(Compaction.prepare(source, topic))
        val frontier = b.scalar(source, "SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id}")
        source.connection.use { c -> c.createStatement().use { it.execute("TRUNCATE jpgmq.compaction_candidates") } }
        val failure = runCatching { transaction(source) { Compaction.publish(it, topic, pending) } }.exceptionOrNull()
        check(failure?.message == "Compaction candidate records are missing.")
        check(b.scalar(source, "SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id}") == frontier)
        check(Compaction.prepare(source, topic) == pending) // The current LOGGED protocol does not rebuild lost ready candidates.
        check(transaction(source) { Retention.prepareReclamation(it, topic) } != pending.window)
        check(b.scalar(source, "SELECT count(*) FROM jpgmq.compacted_${topic.id}") == "4096")
        return mapOf("waves" to waves, "lost_candidates_error" to failure.message,
            "frontier_unchanged" to frontier, "ready_job_still_returned" to true, "base_rows_preserved" to 4096,
            "note" to "Fixture-only persistence changes. TRUNCATE models loss, not an actual server crash or standby promotion. DDL conversion excluded from timings.")
    }

    private fun memoryCandidates(source: DataSource): Map<String, Any?> {
        val topic = transaction(source) { Jpgmq.createTopic(it, TopicConfig("memory-candidates", 1, true, compactionLag = Duration.ofMillis(1), tombstoneRetention = Duration.ofMillis(1))) }
        val memory = MemoryCandidates(source)
        val counted = DeliveryBenchmark.CountedSource(memory)
        val publisher = Publisher(source, topic)
        val input = List(4096) { n -> PublishRecord(ByteArray(256) { 3 }, byteArrayOf((n / 256).toByte(), n.toByte()), partition = 0) }
        val waves = mutableListOf<Map<String, Any?>>()
        val began = lsn(source)
        for (wave in 0..5) {
            memory.enabled = wave % 2 == 1
            publisher.publish(input)
            transaction(source) { StorageWindows.provision(it, topic, wave + 1L) }
            transaction(source) { StorageWindows.activate(it, topic, wave + 1L) }
            source.connection.use { c -> c.createStatement().use { it.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE topic_id=${topic.id} AND state='sealed'") } }
            counted.clearTimings()
            val head = lsn(source); val start = System.nanoTime()
            val job = checkNotNull(Compaction.prepare(counted, topic))
            check(transaction(counted) { Compaction.publish(it, topic, job) })
            waves.add(mapOf("wave" to wave, "memory" to memory.enabled, "ms" to (System.nanoTime() - start) / 1e6,
                "wal_bytes" to wal(source, head), "stages" to counted.timingSummary()))
            check(!transaction(counted) { Compaction.publish(it, topic, job) })
            check(b.scalar(source, "SELECT count(*) FROM jpgmq.compacted_${topic.id}") == "4096")
            PartitionReader(source, topic).use { check(it.read(0, wave.toLong() * 4096, ReadLimits(10000, 8388608)).records.size == 4096) }
        }
        // Simulate losing all process-local preparation after a committed READY transition.
        publisher.publish(input)
        transaction(source) { StorageWindows.provision(it, topic, 7) }
        transaction(source) { StorageWindows.activate(it, topic, 7) }
        source.connection.use { c -> c.createStatement().use { it.execute("UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '1 second' WHERE topic_id=${topic.id} AND state='sealed'") } }
        val job = checkNotNull(Compaction.prepare(counted, topic))
        memory.offsets = null
        check(transaction(source) { Retention.prepareReclamation(it, topic) } != job.window)
        // A replacement must reprepare under the existing controller, never treat READY as sufficient.
        transaction(source) { c ->
            Compaction.lockController(c, topic)
            c.createStatement().use { it.execute("""UPDATE jpgmq.compaction_state SET status='building',target_offset=NULL,
                source_records=NULL,source_bytes=NULL,winner_count=NULL WHERE topic_id=${topic.id} AND job_id=${job.id} AND status='ready'""") }
        }
        val rebuilt = checkNotNull(Compaction.prepare(counted, topic))
        check(rebuilt == job)
        transaction(counted) { c -> check(Compaction.publish(c, topic, rebuilt)); c.rollback() }
        check(b.scalar(source, "SELECT next_offset FROM jpgmq.compaction_frontiers WHERE topic_id=${topic.id}") == job.startOffset.toString())
        check(transaction(counted) { Compaction.publish(it, topic, rebuilt) })
        check(!transaction(counted) { Compaction.publish(it, topic, job) })
        check(wal(source, began) < 64L * 1024 * 1024)
        return mapOf("waves" to waves, "wal_total" to wal(source, began), "lost_memory_reprepared" to true,
            "rollback_preserved_frontier" to true, "publication_retry_noop" to true,
            "note" to "SQL interception experiment, not a supported protocol. Full source matching and base/frontier transaction retained; candidate writes and their FK checks bypassed without altering constraints. Recovery explicitly restarts READY preparation. Concurrent replacement/failover qualification remains unimplemented.")
    }

    private class MemoryCandidates(private val delegate: DataSource) : DataSource by delegate {
        var enabled = false
        var offsets: List<Long>? = null
        private val identity = mutableMapOf<Int, Long>()
        override fun getConnection(): Connection {
            val raw = delegate.connection
            return object : Connection by raw {
                override fun prepareStatement(sql: String): PreparedStatement {
                    if (!enabled) return raw.prepareStatement(sql)
                    val insert = sql.trimStart().startsWith("INSERT INTO jpgmq.compaction_candidates")
                    val query = if (sql.contains("FROM jpgmq.compaction_candidates c")) {
                        val array = checkNotNull(offsets) { "Process-local preparation was lost; reprepare first." }.joinToString(",")
                        sql.replace("FROM jpgmq.compaction_candidates c", "FROM (SELECT ${identity.getValue(3)}::int AS partition_id,${identity.getValue(4)}::bigint AS window_id,unnest(ARRAY[$array]::bigint[]) AS record_offset) c")
                            .replace("WHERE c.topic_id=? AND c.job_id=?", "WHERE ?::bigint=${identity.getValue(1)} AND ?::bigint=${identity.getValue(2)}")
                    } else sql
                    val statement = raw.prepareStatement(query)
                    if (!insert) return statement
                    return object : PreparedStatement by statement {
                        override fun setLong(index: Int, value: Long) { identity[index] = value; statement.setLong(index, value) }
                        override fun setInt(index: Int, value: Int) { identity[index] = value.toLong(); statement.setInt(index, value) }
                        override fun setArray(index: Int, value: java.sql.Array) {
                            offsets = (value.array as Array<*>).map { (it as Number).toLong() }
                            statement.setArray(index, value)
                        }
                        override fun executeUpdate(): Int = checkNotNull(offsets).size
                    }
                }
            }
        }
    }

    private fun query(connection: Connection, sql: String): List<Map<String, String?>> = connection.createStatement().use { statement ->
        statement.executeQuery(sql).use { rows -> buildList {
            while (rows.next()) add((1..rows.metaData.columnCount).associate { rows.metaData.getColumnLabel(it) to rows.getString(it) })
        } }
    }
    private fun slru(source: DataSource) = source.connection.use { query(it, "SELECT name,blks_zeroed,blks_hit,blks_read,blks_written,flushes FROM pg_stat_slru WHERE name LIKE 'multixact_%' ORDER BY name") }
    private fun mxid(source: DataSource) = b.scalar(source, "SELECT mxid_age('1'::xid)").toLong()
    private fun lsn(source: DataSource) = b.scalar(source, "SELECT pg_current_wal_insert_lsn()::text")
    private fun wal(source: DataSource, start: String) = b.scalar(source, "SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$start'::pg_lsn)::bigint").toLong()
    private fun summary(values: List<Double>): Map<String, Double> = if (values.isEmpty()) emptyMap() else values.sorted().let {
        mapOf("p50" to it[it.size / 2], "p95" to it[(it.size * .95).toInt().coerceAtMost(it.lastIndex)], "max" to it.last())
    }
    private fun <T> transaction(source: DataSource, action: (Connection) -> T): T = source.connection.use { connection ->
        connection.autoCommit = false
        try { action(connection).also { connection.commit() } }
        catch (failure: Throwable) { runCatching { connection.rollback() }; throw failure }
    }
}
