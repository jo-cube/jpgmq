package io.github.jocube.jpgmq

import org.junit.jupiter.api.Assertions.*
import org.junit.jupiter.api.Test
import org.postgresql.ds.PGSimpleDataSource
import java.sql.Connection
import java.sql.PreparedStatement
import java.sql.ResultSet
import java.sql.SQLWarning
import java.sql.Statement
import java.time.Duration
import java.time.Duration.ZERO
import java.time.Instant
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import javax.sql.DataSource

internal class CompactTripTest : TripTest() {
    override val policy = CleanupPolicy.COMPACT
}

internal open class TripTest : StorageFixture() {
    open val telemetryOverhead: Boolean = false
    private val fullGuard get() = !multiple && !telemetryOverhead

    /**
     * Exact cost budget for one public operation:
     * - [statements]: JDBC executions plus planner statements (excluding transaction control)
     * - [trips]: wire request/response turns counted by [Meter]
     * - [wal]: max WAL bytes reported by PostgreSQL auto_explain
     * - [pages]: max shared buffer hits + reads reported by auto_explain
     * - [reason]: why this ceiling exists
     */
    private data class Budget(
        val statements: Int,
        val trips: Int,
        val wal: Long,
        val pages: Long,
        val reason: String,
    )

    private data class Cost(val statements: Int, val trips: Long, val wal: Long, val pages: Long, val fpi: Long)

    private class CostMeter(private val delegate: DataSource) : DataSource by delegate {
        @Volatile var active = false
        val statements = AtomicInteger()
        val wal = AtomicLong()
        val pages = AtomicLong()
        val fpi = AtomicLong()

        fun reset() {
            statements.set(0)
            wal.set(0)
            pages.set(0)
            fpi.set(0)
        }

        private fun collect(statement: Statement, sql: String?) {
            if (!active) return
            statements.incrementAndGet()
            val plans = mutableListOf<String>()
            var w: SQLWarning? = statement.warnings
            while (w != null) {
                val msg = w.message
                if (msg != null && "\"Plan\":" in msg) plans.add(msg)
                w = w.nextWarning
            }
            if (plans.isEmpty()) return
            // CALL has no outer plan. Indexed queries have two top-level SELECTs.
            // Other statements emit the cumulative top-level plan last.
            val selected = when {
                sql?.trimStart()?.startsWith("CALL ", ignoreCase = true) == true -> plans
                sql?.startsWith(INDEXED_PLAN) == true -> {
                    // The block preflight's portal can close here too.
                    check(plans.size == 2 || plans.size == 3 && "pg_current_xact_id()" in plans.first())
                    statements.incrementAndGet()
                    plans
                }
                else -> listOf(plans.last())
            }
            for (plan in selected) {
                val fields = topLevelPlanFields(plan)
                pages.addAndGet(jsonLong(fields, "Shared Hit Blocks") + jsonLong(fields, "Shared Read Blocks"))
                wal.addAndGet(jsonLong(fields, "WAL Bytes"))
                fpi.addAndGet(jsonLong(fields, "WAL FPI"))
            }
        }

        /** Extract only top-level fields of the root "Plan" object, skipping nested "Plans": [...] arrays. */
        private fun topLevelPlanFields(json: String): String {
            val start = json.indexOf("\"Plan\":")
            if (start < 0) return ""
            val brace = json.indexOf('{', start)
            if (brace < 0) return ""
            val out = StringBuilder()
            var depth = 0
            var inString = false
            var escaped = false
            for (i in brace until json.length) {
                val ch = json[i]
                if (inString) {
                    if (depth == 1) out.append(ch)
                    if (escaped) escaped = false
                    else if (ch == '\\') escaped = true
                    else if (ch == '"') inString = false
                    continue
                }
                when (ch) {
                    '"' -> {
                        inString = true
                        if (depth == 1) out.append(ch)
                    }
                    '{', '[' -> {
                        depth++
                        if (depth == 1) out.append(ch)
                    }
                    '}', ']' -> {
                        if (depth == 1) out.append(ch)
                        depth--
                        if (depth == 0) break
                    }
                    else -> if (depth == 1) out.append(ch)
                }
            }
            return out.toString()
        }

        private fun jsonLong(text: String, key: String): Long {
            val token = "\"$key\": "
            val idx = text.indexOf(token)
            if (idx < 0) return 0L
            return text.substring(idx + token.length).takeWhile { it.isDigit() }.toLongOrNull() ?: 0L
        }

        override fun getConnection(): Connection {
            val raw = delegate.connection
            return object : Connection by raw {
                override fun prepareStatement(sql: String): PreparedStatement {
                    val ps = raw.prepareStatement(sql)
                    return object : PreparedStatement by ps {
                        override fun executeQuery(): ResultSet = ps.executeQuery().also { collect(ps, sql) }
                        override fun executeUpdate(): Int = ps.executeUpdate().also { collect(ps, sql) }
                        override fun execute(): Boolean = ps.execute().also { collect(ps, sql) }
                        override fun toString(): String = ps.toString()
                    }
                }

                override fun createStatement(): Statement {
                    val s = raw.createStatement()
                    return object : Statement by s {
                        override fun executeQuery(sql: String): ResultSet = s.executeQuery(sql).also { collect(s, sql) }
                        override fun executeUpdate(sql: String): Int = s.executeUpdate(sql).also { collect(s, sql) }
                        override fun execute(sql: String): Boolean = s.execute(sql).also { collect(s, sql) }
                        override fun toString(): String = s.toString()
                    }
                }
            }
        }
    }

    /**
     * Populate enough background rows in heads, members, assignments, log and latest so that
     * a missing index or full table scan visibly exceeds the per-operation page budget.
     */
    private fun seedBackground() {
        // Keep the explicit ANALYZE snapshots stable through the held transaction.
        // Only ordinary tables (including log leaves) in this disposable database.
        db.execute("""
            DO $$ DECLARE t regclass;
            BEGIN
                FOR t IN SELECT oid FROM pg_class WHERE relnamespace='jpgmq'::regnamespace AND relkind='r' LOOP
                    EXECUTE format('ALTER TABLE %s SET (autovacuum_enabled=false)', t);
                END LOOP;
            END $$;
            INSERT INTO jpgmq.heads(topic_id, partition_id, next_offset)
            SELECT 900000 + t, p, 0 FROM generate_series(1, 150) t, generate_series(0, 9) p;
            INSERT INTO jpgmq.groups(name)
            SELECT 'bg_' || g FROM generate_series(1, 600) g;
            INSERT INTO jpgmq.members(group_id, member_id, topics, lease_until)
            SELECT id, gen_random_uuid(), ARRAY[900001::bigint], now() + interval '1 hour'
            FROM jpgmq.groups WHERE name LIKE 'bg_%';
            INSERT INTO jpgmq.assignments(group_id, topic_id, partition_id, position)
            SELECT g.id, 900001, p, 0
            FROM jpgmq.groups g, generate_series(0, 3) p WHERE g.name LIKE 'bg_%'
        """)
        if (topic.compacted) {
            db.execute("""
                INSERT INTO jpgmq.latest_${topic.id}(record_offset, appended_at, compacted_at, partition_id, key_hash, key, value)
                SELECT n, timestamptz '2026-01-01' + n * interval '1 second', now(), p,
                       substr(sha256(('bg-' || p || '-' || n)::bytea), 1, 16), ('bg-' || p || '-' || n)::bytea,
                       sha512(('a' || p || ':' || n)::bytea) || sha512(('b' || p || ':' || n)::bytea) ||
                       sha512(('c' || p || ':' || n)::bytea) || sha512(('d' || p || ':' || n)::bytea)
                FROM generate_series(1, 3) p, generate_series(0, 499) n
            """)
        }
        val base = if (topic.compacted) 500 else 0
        db.execute("""
            INSERT INTO jpgmq.log_${topic.id}(partition_id, slot, base_offset, last_offset, bytes, keys, vals, key_prints, appended_at)
            SELECT p, 0, $base + n, $base + n, 264, ARRAY[('bg-' || p || '-' || n)::bytea],
                   ARRAY[sha512(('a' || p || ':' || n)::bytea) || sha512(('b' || p || ':' || n)::bytea) ||
                         sha512(('c' || p || ':' || n)::bytea) || sha512(('d' || p || ':' || n)::bytea)],
                   ARRAY[((crc32c(('bg-' || p || '-' || n)::bytea) + 2147483648) % 4294967296 - 2147483648)::int],
                   timestamptz '2026-01-01' + n * interval '1 second'
            FROM generate_series(1, 3) p, generate_series(0, 499) n
        """)
        db.execute("ANALYZE")
    }

    @Test fun `warm JDBC turns include driver traffic with auto commit disabled`() {
        db.executeAsAdmin("""
            ALTER ROLE ${db.name} SET session_preload_libraries='auto_explain';
            ALTER ROLE ${db.name} SET auto_explain.log_min_duration=0;
            ALTER ROLE ${db.name} SET auto_explain.log_parameter_max_length=0;
            ALTER ROLE ${db.name} SET auto_explain.log_level='notice';
            ALTER ROLE ${db.name} SET auto_explain.log_analyze=on;
            ALTER ROLE ${db.name} SET auto_explain.log_timing=off;
            ALTER ROLE ${db.name} SET auto_explain.log_buffers=on;
            ALTER ROLE ${db.name} SET auto_explain.log_wal=on;
            ALTER ROLE ${db.name} SET auto_explain.log_format='json';
            ALTER ROLE ${db.name} SET auto_explain.log_nested_statements=on
        """)
        if (fullGuard) seedBackground()
        val measured = db.proxied(db.port) as PGSimpleDataSource
        measured.socketFactory = Meter::class.java.name
        val meter = CostMeter(measured)
        oneSlot(meter) { isAutoCommit = false }.use { pool ->
            pool.connection.close()
            val failures = mutableListOf<String>()

            fun measure(action: () -> Unit): Cost {
                meter.reset()
                val startTrips = Meter.trips.get()
                meter.active = true
                try {
                    action()
                } finally {
                    meter.active = false
                }
                return Cost(
                    meter.statements.get(),
                    Meter.trips.get() - startTrips,
                    meter.wal.get(),
                    meter.pages.get(),
                    meter.fpi.get(),
                )
            }

            fun check(label: String, budget: Budget, verifyPool: Boolean = true, action: () -> Unit) {
                val cost = measure(action)
                if (budget.pages > 0 && cost.pages == 0L) {
                    failures.add("$label recorded 0 pages (auto_explain notice missing)")
                }
                if (cost.statements > budget.statements) {
                    failures.add("$label statements grew from <=${budget.statements} to ${cost.statements} (${budget.reason})")
                }
                if (cost.trips != budget.trips.toLong()) {
                    failures.add("$label trips changed from ${budget.trips} to ${cost.trips} (${budget.reason})")
                }
                val effectiveWal = if (cost.fpi > 0 && cost.wal > budget.wal) (cost.wal - cost.fpi * 8192).coerceAtLeast(0) else cost.wal
                if (effectiveWal > budget.wal) {
                    failures.add("$label WAL grew from <=${budget.wal} B to ${cost.wal} B (fpi=${cost.fpi}) (${budget.reason})")
                }
                if (cost.pages > budget.pages) {
                    failures.add("$label pages grew from <=${budget.pages} to ${cost.pages} (${budget.reason})")
                }
                if (verifyPool) {
                    pool.connection.use { raw ->
                        assertFalse(raw.autoCommit)
                        assertEquals(2000, raw.networkTimeout)
                        assertEquals("on/on", raw.strings("SELECT current_setting('enable_seqscan')||'/'||current_setting('enable_bitmapscan')").single())
                    }
                }
            }

            val traceWal = if (telemetryOverhead) 120L else 0L
            val record = PublishRecord(topic, keyFor(0), "payload".toByteArray(), partition = if (topic.compacted) null else 0)
            val config = PublisherConfig { automaticCleanup = false; requestTimeout = Duration.ofSeconds(1) }

            // 1. Topic administration: openTopic and createTopic
            pool.connection.use { raw ->
                raw.autoCommit = true
                try {
                    Jpgmq.openTopic(raw, topic.config.name)
                    check("openTopic", Budget(1, 1, 0, 8, "single unique-index lookup on jpgmq.topics"), verifyPool = false) {
                        Jpgmq.openTopic(raw, topic.config.name)
                    }
                } finally {
                    raw.autoCommit = false
                }
            }
            if (fullGuard) {
                val expectedStmts = if (topic.compacted) 16 else 12
                val expectedTrips = expectedStmts + 1
                val expectedWal = if (topic.compacted) 2600L else 1600L
                val expectedPages = if (topic.compacted) 170L else 130L
                pool.connection.use { raw ->
                    check("createTopic", Budget(expectedStmts, expectedTrips, expectedWal, expectedPages,
                        "topic row, log parent, 8 leaves, view, heads" + if (topic.compacted) ", latest, marker index, floors" else ""), verifyPool = false) {
                        Jpgmq.createTopic(raw, TopicConfig("budget_new", 4) { cleanupPolicy = policy })
                        raw.rollback()
                    }
                }
            }

            // 2. Publishing
            Publisher(pool, config).use { p ->
                repeat(3) { p.publish(record) }
                db.execute("ANALYZE")
                p.publish(record)
                check("single", Budget(1, 1, 450 + traceWal, 14, "one head update by PK + one log row insert")) { p.publish(record) }
                check("batch", Budget(1, 1, 600 + traceWal * 6, 14, "one head update by PK + one 6-record log row")) { p.publish(List(6) { record }) }
                pool.connection.use { raw ->
                    check("caller", Budget(1, 1, 450 + traceWal, 14, "one statement inside caller transaction"), verifyPool = false) {
                        p.publish(raw, listOf(record))
                    }
                    raw.rollback()
                }
                check("send", Budget(1, 1, 450 + traceWal, 14, "one gathered batch write")) { p.send(record).get() }
            }

            // 3. Membership: heartbeat, takeover, leave
            val group = Membership(pool, ConsumerConfig("probe"), subscription)
            val first = group.join()
            db.execute("ANALYZE")
            // ANALYZE on a separate connection can outlast the pool's validation window.
            pool.connection.close()
            check("heartbeat", Budget(1, 1, 180, 14, "one member lease update by PK")) {
                assertTrue(group.heartbeat(first, System.nanoTime() + 45_000_000_000L))
            }
            lateinit var second: Member
            check("takeover", Budget(10, 11, if (multiple) 2000L else 1200L, if (multiple) 110L else 85L,
                "group lock, member insert, indexed assignment transfer, commit")) {
                second = group.join()
            }
            check("leave", Budget(7, 8, if (multiple) 1300L else 750L, if (multiple) 65L else 50L,
                "group lock, member delete, indexed assignment transfer, commit")) {
                group.rebalance(second)
            }
            group.rebalance(first)
            // Remove dead versions from takeover and leave. Otherwise an unrelated
            // commit or seek can pay their on-access pruning WAL.
            db.execute("VACUUM jpgmq.assignments")

            // 4. Consumer: join+read, commit, buffer, effects, seek, read, lost reply, boundaries, time search, gap/restart
            val tp = TopicPartition(topic, 0)
            val faults = LostReplies(pool)
            consumer(faults, limit = 1).use { c ->
                lateinit var batch: ConsumerBatch
                // Even one-page tables now pay for index probes. Include the
                // extra topic's heads and floors in the paired read.
                check("join + read", Budget(12, 12, if (multiple) 4500L else 2600L,
                    when {
                        multiple -> 195L
                        fullGuard -> if (topic.compacted) 205L else 250L
                        else -> if (topic.compacted) 140L else 130L
                    },
                    "join transaction plus first indexed page read")) {
                    batch = c.poll(ZERO)
                }
                check("commit", Budget(2, 1, if (multiple) 320L else 180L, if (multiple) 20L else 18L,
                    "single assignment position update by PK")) { c.commit(batch) }
                check("duplicate", Budget(0, 0, 0, 0, "no unsaved progress")) { c.commit() }
                check("buffer", Budget(0, 0, 0, 0, "served from local fetch buffer")) { batch = c.poll(ZERO) }
                check("block", Budget(3, 3, 220, 20, "begin check + effects + position update + commit")) { c.commit(batch) {} }
                check("seek", Budget(2, 1, 200, 18, "single assignment seek update by PK")) { c.seek(tp, 0) }
                check("read", Budget(2, 1, 120, when {
                    multiple -> 80L
                    fullGuard -> if (topic.compacted) 90L else 78L
                    else -> if (topic.compacted) 68L else 55L
                }, "single indexed page read query")) { batch = c.poll(ZERO) }
                faults.loseWrite = true
                check("lost reply", Budget(3, 2, 360, 34, "lost update + single recovery fence")) { c.commit(batch) }
                check("seek end", Budget(2, 1, 230, 22, "single assignment update from head")) { c.seekToEnd(tp) }
                check("poll idle", Budget(2, 1, 120, when {
                    multiple -> 42L
                    fullGuard -> if (topic.compacted) 36L else 27L
                    else -> if (topic.compacted) 28L else 17L
                }, "single indexed read seeing no unread offsets")) {
                    assertTrue(c.poll(ZERO).isEmpty())
                }
                check("beginningOffsets", Budget(2, 1, 0, if (topic.compacted) 7L else if (fullGuard) 28L else 25L, "head and floor or first log row")) {
                    c.beginningOffsets(listOf(tp))
                }
                check("endOffsets", Budget(1, 1, 0, 8, "single head lookup by PK")) { c.endOffsets(listOf(tp)) }
                c.offsetsForTimes(mapOf(tp to Instant.EPOCH))
                check("offsetsForTimes", Budget(1, 1, 120, if (fullGuard) 130L else 36L, "binary search on one partition")) {
                    c.offsetsForTimes(mapOf(tp to Instant.EPOCH))
                }
                c.seek(tp, 0)
                if (topic.compacted) {
                    check("restart", Budget(2, 1, 200, 24, "single assignment restart update")) { c.seekToBeginning(tp) }
                    check("clear", Budget(3, 3, 220, 24, "begin check + clear block + restart update + commit")) { c.seekToBeginning(tp) {} }
                } else {
                    db.execute("TRUNCATE jpgmq.log_${topic.id}_0")
                    check("gap", Budget(2, 1, 120, if (multiple) 63L else if (fullGuard) 47L else 38L,
                        "single indexed read detecting expired gap")) {
                        assertThrows(ExpiredMessagesException::class.java) { c.poll(ZERO) }
                    }
                }
            }

            // 5. Cleanup: warm maintain once for PL/pgSQL compilation, then budget steady-state passes
            // Publish the writer's insert counts before an idle compacted topic samples
            // them. A later statistics flush would wake it during the resting check.
            pool.borrow { it.strings("SELECT pg_stat_force_next_flush()") }
            maintain(pool)
            db.execute("UPDATE jpgmq.cleanup_clock SET looked_at='-infinity',reported_at='-infinity'")
            check("cleanup", Budget(1, 1, 220, if (multiple) 45L else 30L, "one maintain procedure call")) { maintain(pool) }
            db.execute("UPDATE jpgmq.cleanup_clock SET looked_at='-infinity',reported_at='-infinity'")
            check("automatic with report", Budget(2, 2, 320, 48, "maintain pass plus separate cleanup_report over 150 bg topics")) {
                CleanupSchedule().run(pool, null)
            }
            check("automatic", Budget(1, 1, 120, 10, "resting automatic pass checks clock only")) {
                CleanupSchedule().run(pool, null)
            }

            // 6. Public SQL lookups, monitoring views, and held-transaction regime (once per policy)
            if (fullGuard) {
                val lookupKey = keyFor(0) ?: "k0".toByteArray()
                val keyedRecord = PublishRecord(topic, lookupKey, "payload".toByteArray(), partition = if (topic.compacted) null else 0)
                // On DELETE, TRUNCATE above emptied log_0; re-seed partitions 1..3 background rows for SQL checks.
                if (!topic.compacted) {
                    db.execute("""
                        INSERT INTO jpgmq.log_${topic.id}(partition_id, slot, base_offset, last_offset, bytes, keys, vals, key_prints, appended_at)
                        SELECT p, 0, 500 + n, 500 + n, 264, ARRAY[('bg-' || p || '-' || n)::bytea],
                               ARRAY[sha512(('a' || p || ':' || n)::bytea) || sha512(('b' || p || ':' || n)::bytea) ||
                                     sha512(('c' || p || ':' || n)::bytea) || sha512(('d' || p || ':' || n)::bytea)],
                               ARRAY[((crc32c(('bg-' || p || '-' || n)::bytea) + 2147483648) % 4294967296 - 2147483648)::int],
                               timestamptz '2026-01-01' + n * interval '1 second'
                        FROM generate_series(1, 3) p, generate_series(0, 499) n
                    """)
                }
                Publisher(pool, config).use { p ->
                    repeat(5) { p.publish(keyedRecord) }
                }
                if (topic.compacted) {
                    // Warm fold once, then budget a second steady-state fold pass on partition 0.
                    for (round in 1..2) {
                        if (round == 2) Publisher(pool, config).use { p -> repeat(5) { p.publish(keyedRecord) } }
                        db.execute("UPDATE jpgmq.topics SET opened_at=now()-interval '10 days', next_run='-infinity', fold_partition=0 WHERE id=${topic.id}")
                        repeat(3) { maintain(pool) }
                        db.execute("UPDATE jpgmq.topics SET next_phase=1, fold_partition=0, next_run='-infinity' WHERE id=${topic.id}")
                        if (round == 1) maintain(pool)
                        else check("cleanup fold", Budget(1, 1, 1200, 96, "one steady-state compacted fold pass")) { maintain(pool) }
                    }
                    Publisher(pool, config).use { it.publish(keyedRecord) }
                }
                // Expose partitions 1..3's background rows to SQL lookups now that cleanup/consumer phases are done.
                if (topic.compacted) {
                    db.execute("""
                        UPDATE jpgmq.floors SET compacted_to = 500, live_keys = 500 WHERE topic_id = ${topic.id} AND partition_id BETWEEN 1 AND 3;
                        UPDATE jpgmq.heads SET next_offset = 1000, segment_start = 500 WHERE topic_id = ${topic.id} AND partition_id BETWEEN 1 AND 3
                    """)
                } else {
                    db.execute("UPDATE jpgmq.heads SET next_offset = 1000 WHERE topic_id = ${topic.id} AND partition_id BETWEEN 1 AND 3")
                }
                db.execute("ANALYZE")
                val tname = topic.config.name
                val lastOffset = scalar("SELECT next_offset - 1 FROM jpgmq.heads WHERE topic_id=${topic.id} AND partition_id=0").toLong()
                fun sqlCall(label: String, budget: Budget, sql: String) {
                    pool.connection.use { c ->
                        c.autoCommit = true
                        try {
                            c.createStatement().use { it.executeQuery(sql).close() }
                            check(label, budget, verifyPool = false) {
                                c.createStatement().use { it.executeQuery(sql).use { r -> while (r.next()) {} } }
                            }
                        } finally {
                            c.autoCommit = false
                        }
                    }
                }
                val keyHex = lookupKey.joinToString("") { "%02x".format(it) }
                sqlCall("sql message_at", Budget(1, 1, 0, 50, "indexed offset probe on partition 0"),
                    "SELECT * FROM jpgmq.message_at('$tname', 0, $lastOffset)")
                sqlCall("sql latest_value", Budget(1, 1, 0, 225, "indexed key probe across 4 partitions (fingerprint skips 1500 bg rows)"),
                    "SELECT * FROM jpgmq.latest_value('$tname', decode('$keyHex','hex'))")
                sqlCall("sql messages_for_key", Budget(1, 1, 0, 75, "indexed key history scan on partition 0"),
                    "SELECT * FROM jpgmq.messages_for_key('$tname', decode('$keyHex','hex'), 0)")
                sqlCall("sql latest_messages", Budget(1, 1, 0, 52, "reverse index scan on partition 0"),
                    "SELECT * FROM jpgmq.latest_messages('$tname', 5, 0)")
                sqlCall("sql messages_since", Budget(1, 1, 0, 165, "time binary search plus read on partition 0"),
                    "SELECT * FROM jpgmq.messages_since('$tname', '-infinity', 5, 0)")
                sqlCall("sql offsets_for_times", Budget(1, 1, 0, 130, "binary search on partition 0"),
                    "SELECT * FROM jpgmq.offsets_for_times('$tname', '-infinity', 0)")
                sqlCall("view topic_overview", Budget(1, 1, 0, 15, "single topic catalog + 4 heads"),
                    "SELECT * FROM jpgmq.topic_overview WHERE topic = '$tname'")
                sqlCall("view partitions", Budget(1, 1, 0, 14, "indexed heads + topic + segment for one topic"),
                    "SELECT * FROM jpgmq.partitions WHERE topic = '$tname'")
                sqlCall("view consumer_lag", Budget(1, 1, 0, 48, "indexed assignments + group + partitions for one group"),
                    "SELECT * FROM jpgmq.consumer_lag WHERE group_name = 'workers'")
                sqlCall("view cleanup", Budget(1, 1, 0, 48, "topic + 150-topic heads backlog aggregate + segment + clock"),
                    "SELECT * FROM jpgmq.cleanup WHERE topic = '$tname'")
                if (topic.compacted) {
                    sqlCall("view compaction", Budget(1, 1, 0, 18, "4 floors + topic + 4 heads"),
                        "SELECT * FROM jpgmq.compaction WHERE topic = '$tname'")
                }

                // 7. Held-transaction regime: 2,000 committed updates behind an open REPEATABLE READ snapshot.
                val heldGroup = ConsumerConfig("held_g") {
                    automaticCleanup = false
                    autoOffsetReset = AutoOffsetReset.LATEST
                    maxPollRecords = 1
                }
                Consumer(pool, heldGroup).use { c ->
                    c.subscribe(topic)
                    Publisher(pool, config).use { p ->
                        repeat(3) {
                            p.publish(keyedRecord)
                            c.commit(c.poll(ZERO))
                        }
                        db.execute("ANALYZE")
                        p.publish(keyedRecord)
                        c.commit(c.poll(ZERO))
                        source.connection.use { snap ->
                            snap.autoCommit = false
                            snap.transactionIsolation = Connection.TRANSACTION_REPEATABLE_READ
                            snap.createStatement().use { it.executeQuery("SELECT count(*) FROM jpgmq.topics").use { r -> r.next() } }
                            try {
                                source.connection.use { churn ->
                                    churn.autoCommit = true
                                    churn.prepareStatement("UPDATE jpgmq.heads SET next_offset = next_offset WHERE topic_id=? AND partition_id=0").use { s ->
                                        s.setLong(1, topic.id)
                                        repeat(2000) { s.executeUpdate() }
                                    }
                                    churn.prepareStatement("UPDATE jpgmq.assignments SET position = position WHERE topic_id=? AND partition_id=0").use { s ->
                                        s.setLong(1, topic.id)
                                        repeat(2000) { s.executeUpdate() }
                                    }
                                    if (topic.compacted) {
                                        churn.prepareStatement("UPDATE jpgmq.latest_${topic.id} SET value = value WHERE partition_id=0").use { s ->
                                            repeat(2000) { s.executeUpdate() }
                                        }
                                    }
                                }
                                pool.connection.close()
                                check("held publish", Budget(1, 1, 450, 75, "2000 MVCC versions on heads behind open snapshot")) {
                                    p.publish(keyedRecord)
                                }
                                lateinit var b: ConsumerBatch
                                check("held poll", Budget(2, 1, 150, if (topic.compacted) 180L else 155L,
                                    "2000 MVCC versions on heads+assignments")) {
                                    b = c.poll(ZERO)
                                }
                                assertEquals(1, b.size)
                                check("held commit", Budget(2, 1, 220, if (topic.compacted) 225L else 175L,
                                    "2000 MVCC versions on assignments")) {
                                    c.commit(b)
                                }
                                check("held poll idle", Budget(2, 1, 150, if (topic.compacted) 165L else 135L,
                                    "2000 MVCC versions on heads+assignments")) {
                                    assertTrue(c.poll(ZERO).isEmpty())
                                }
                                if (topic.compacted) {
                                    // The first read after ANALYZE can log PostgreSQL's cleanup of its own statistics.
                                    sqlCall("held latest_value", Budget(1, 1, 0, 330, "2000 MVCC versions on latest key"),
                                        "SELECT * FROM jpgmq.latest_value('$tname', decode('$keyHex','hex'))")
                                }
                            } finally {
                                snap.rollback()
                            }
                        }
                    }
                }
            }

            if (failures.isNotEmpty()) {
                fail<Unit>("Cost budget exceeded:\n" + failures.joinToString("\n") { " - $it" })
            }
        }
    }
}
