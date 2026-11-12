package jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.time.Duration
import javax.sql.DataSource

internal object StorageAmplificationBenchmark {
    private val b=AcceptanceBenchmark
    private val directory=Path.of("build/amplification")
    private const val keys=4096
    private const val partitions=4
    private const val records=8192

    suspend fun run(args: List<String>) {
        val bytes=when(args.singleOrNull()?:"small") { "small" -> 256;"toast", "toast-baseline" -> 8192;else -> error("Use storage small, storage toast, or storage toast-baseline") }
        Files.createDirectories(directory)
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource=database.source;maximumPoolSize=4;minimumIdle=4;connectionTimeout=2000
                validationTimeout=1000;maxLifetime=0;keepaliveTime=0
            }).use { pool ->
                Jpgmq.initialize(pool)
                check(b.scalar(pool,"SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')")=="on:on:on")
                List(4) { pool.connection }.forEach(Connection::close)
                val mutations=if(args.singleOrNull()=="toast-baseline")listOf("delete_insert") else listOf("delete_insert","merge")
                val sources=List(mutations.size) { AcceptanceBenchmark.CountedSource(pool) }
                val topics=mutations.map { name -> transaction(pool) {
                    Jpgmq.createTopic(it,TopicConfig(name,partitions,true,Duration.ofMillis(1)))
                } }
                val work=mutations.indices.map { if(mutations[it]=="merge")BaseMutationExperiment(sources[it]) else sources[it] }
                val expected=List(mutations.size) { HashMap<Int,Pair<Long,Long?>>() }
                val samples=ArrayList<Map<String,Any?>>()
                val jobs=ArrayList<Map<String,Any?>>()
                val wal=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                val template=ByteArray(bytes).also(java.util.Random(42)::nextBytes)
                val blocks=LongArray(mutations.size)
                for(wave in 0..2) {
                    // Alternate order so one mutation does not always run on a colder JVM/cache.
                    for(index in if(wave%2==0)mutations.indices.toList() else mutations.indices.reversed()) {
                        val topic=topics[index];val source=work[index];val counted=sources[index]
                        val publisher=Publisher(source,topic)
                        val before=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                        val began=System.nanoTime()
                        for(start in 0 until records step 1024) {
                            val input=List(1024) { n ->
                                val sequence=start+n;val key=sequence%keys;val id=wave.toLong()*records+sequence
                                val value=if(wave==1 && key%16==0)null else template.copyOf().also { ByteBuffer.wrap(it).putLong(id) }
                                PublishRecord(value,ByteBuffer.allocate(8).putLong(key.toLong()).array(),
                                    listOf(Header("id",ByteBuffer.allocate(8).putLong(id).array())),key%partitions)
                            }
                            publisher.publish(input).forEachIndexed { n,result ->
                                val sequence=start+n;val key=sequence%keys
                                expected[index][key]=result.offset to if(wave==1 && key%16==0)null else wave.toLong()*records+sequence
                            }
                        }
                        samples.add(mapOf("mutation" to topic.config.name,"wave" to wave,"phase" to "append",
                            "seconds" to (System.nanoTime()-began)/1e9,"wal_bytes" to walBytes(pool,before)))
                        transaction(source) { StorageWindows.provision(it,topic,wave+1L) }
                        transaction(source) { StorageWindows.activate(it,topic,wave+1L) }
                        while(true) {
                            counted.clearTimings()
                            val commits=counted.commits.get();val statements=counted.statements.get()
                            val head=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                            var time=System.nanoTime()
                            val job=Compaction.prepare(source,topic)?:break
                            val prepared=(System.nanoTime()-time)/1e9
                            val stagedWal=walBytes(pool,head)
                            if(wave==1 && job.partition==0 && job.startOffset==records/partitions.toLong()) {
                                val sql=checkNotNull(counted.compactionInputSql)
                                Files.writeString(directory.resolve("selection-$bytes-${topic.config.name}.txt"),selectionPlan(pool,sql,job))
                            }
                            val prepareCounts=counted.timingSummary()
                            val ready=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                            time=System.nanoTime()
                            check(transaction(source) { Compaction.publish(it,topic,job) })
                            jobs.add(mapOf("mutation" to topic.config.name,"wave" to wave,"job" to job.id,
                                "partition" to job.partition,"records" to job.sourceRecords,"bytes" to job.sourceBytes,"keys" to job.keys,
                                "prepare_seconds" to prepared,"publish_seconds" to (System.nanoTime()-time)/1e9,
                                "prepare_wal" to stagedWal,"publish_wal" to walBytes(pool,ready),
                                "commits" to counted.commits.get()-commits,"statements" to counted.statements.get()-statements,
                                "prepare_stages" to prepareCounts,"all_stages" to counted.timingSummary()))
                            if(wave==1 && job.partition==0 && job.startOffset==records/partitions.toLong())
                                Files.writeString(directory.resolve("candidate-$bytes-${topic.config.name}.txt"),candidatePlan(pool,topic,job))
                        }
                        verify(pool,topic,expected[index],template)
                        val snapshot=base(pool,topic,blocks[index])
                        blocks[index]=(snapshot["heap_bytes"] as Long)/8192
                        samples.add(snapshot+mapOf("mutation" to topic.config.name,"wave" to wave,"phase" to "folded"))
                        val cleanupStart=System.nanoTime();val cleanupWal=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                        while(Retention.reclaim(source,topic)) { }
                        while(transaction(source) { WindowMetadata.prune(it,topic) }>0) { }
                        samples.add(mapOf("mutation" to topic.config.name,"wave" to wave,"phase" to "cleanup",
                            "seconds" to (System.nanoTime()-cleanupStart)/1e9,"wal_bytes" to walBytes(pool,cleanupWal)))
                        if(wave==1) {
                            val vacuumStart=System.nanoTime();val vacuumWal=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                            pool.connection.use { it.createStatement().use { s -> s.execute("VACUUM (ANALYZE) jpgmq.compacted_${topic.id}") } }
                            samples.add(base(pool,topic,blocks[index])+mapOf("mutation" to topic.config.name,"wave" to wave,
                                "phase" to "diagnostic_vacuum","seconds" to (System.nanoTime()-vacuumStart)/1e9,"wal_bytes" to walBytes(pool,vacuumWal)))
                        }
                        check(walBytes(pool,wal)<1536L*1024*1024) { "Probe WAL budget exceeded" }
                        check((b.storage(pool)["total_bytes"] as Long)<768L*1024*1024) { "Probe storage budget exceeded" }
                    }
                }
                val settings=listOf("server_version","fsync","synchronous_commit","full_page_writes","shared_buffers","autovacuum_naptime","autovacuum_vacuum_threshold","autovacuum_vacuum_scale_factor","autovacuum_vacuum_cost_delay")
                    .associateWith { b.scalar(pool,"SHOW $it") }
                val result=mapOf("settings" to settings,"value_bytes" to bytes,"keys" to keys,"partitions" to partitions,
                    "records_per_wave" to records,"waves" to 3,"pool" to 4,"samples" to samples,"jobs" to jobs,
                    "total_wal_bytes" to walBytes(pool,wal),"note" to "isolated manual folds; explicit diagnostic VACUUM after wave 1; no capacity claim")
                Files.writeString(directory.resolve("probe-$bytes${if(mutations.size==1)"-baseline" else ""}.json"),b.json(result)+"\n")
                println("AMPLIFICATION value_bytes=$bytes jobs=${jobs.size} WAL=${result["total_wal_bytes"]}; saved to $directory")
                check(pool.hikariPoolMXBean.activeConnections==0)
            }
        }
    }

    internal fun base(source: DataSource,topic: Topic,oldBlocks: Long,previousOffsets: Map<Int,Long>?=null): Map<String,Any?> = source.connection.use { connection ->
        connection.transactionIsolation=Connection.TRANSACTION_REPEATABLE_READ
        connection.isReadOnly=true;connection.autoCommit=false
        val changed=previousOffsets?.takeIf { it.isNotEmpty() }?.entries?.joinToString(" ","CASE partition_id "," ELSE -1 END") { "WHEN ${it.key} THEN ${it.value}" }?:"-1"
        val result=linkedMapOf<String,Any?>()
        fun values(sql: String,vararg names: String) { connection.createStatement().use { statement -> statement.executeQuery(sql).use { rows ->
            check(rows.next());names.forEachIndexed { index,name -> result[name]=rows.getLong(index+1) }
        } } }
        values("""
            SELECT count(*),count(*) FILTER(WHERE value IS NOT NULL),
                coalesce(sum(octet_length(key)::bigint+coalesce(octet_length(value),0)+octet_length(headers)),0),
                count(DISTINCT (ctid::text::point)[0]),coalesce(min((ctid::text::point)[0]),0),coalesce(max((ctid::text::point)[0]),0),
                count(*) FILTER(WHERE (ctid::text::point)[0]<$oldBlocks AND record_offset>($changed)),
                count(*) FILTER(WHERE record_offset>($changed))
            FROM jpgmq.compacted_${topic.id}
        """.trimIndent(),"keys","live_keys","logical_bytes","live_pages","min_live_page","max_live_page","rows_below_old_heap_end","changed_rows")
        values("""
            SELECT pg_relation_size(c.oid),pg_indexes_size(c.oid),pg_total_relation_size(c.oid),
                CASE WHEN c.reltoastrelid=0 THEN 0 ELSE pg_total_relation_size(c.reltoastrelid) END,
                s.n_live_tup,s.n_dead_tup,s.vacuum_count,s.autovacuum_count,s.n_tup_ins,s.n_tup_del,s.n_tup_upd,s.n_tup_hot_upd,
                coalesce(ts.n_live_tup,0),coalesce(ts.n_dead_tup,0),coalesce(ts.vacuum_count,0),coalesce(ts.autovacuum_count,0)
            FROM pg_class c JOIN pg_stat_user_tables s ON s.relid=c.oid
            LEFT JOIN pg_stat_all_tables ts ON ts.relid=c.reltoastrelid WHERE c.oid='jpgmq.compacted_${topic.id}'::regclass
        """.trimIndent(),"heap_bytes","index_bytes","total_bytes","toast_bytes","estimated_live","estimated_dead","vacuum","autovacuum","inserted","deleted","updated","hot_updated","toast_estimated_live","toast_estimated_dead","toast_vacuum","toast_autovacuum")
        result["indexes"]=connection.createStatement().use { statement -> statement.executeQuery("SELECT indexrelname,pg_relation_size(indexrelid) FROM pg_stat_user_indexes WHERE relid='jpgmq.compacted_${topic.id}'::regclass ORDER BY indexrelname").use { rows -> buildMap { while(rows.next())put(rows.getString(1),rows.getLong(2)) } } }
        result["partition_offsets"]=connection.createStatement().use { statement -> statement.executeQuery("SELECT partition_id,max(record_offset) FROM jpgmq.compacted_${topic.id} GROUP BY partition_id ORDER BY partition_id").use { rows -> buildMap<Int,Long> { while(rows.next())put(rows.getInt(1),rows.getLong(2)) } } }
        connection.rollback()
        result
    }

    private fun verify(source: DataSource,topic: Topic,expected: Map<Int,Pair<Long,Long?>>,template: ByteArray) {
        var count=0
        PartitionReader(source,topic).use { reader -> repeat(partitions) { partition ->
            val records=reader.read(partition,0,ReadLimits(10000,64L*1024*1024)).records
            check(records.zipWithNext().all { it.first.offset<it.second.offset })
            records.forEach { record ->
                val key=ByteBuffer.wrap(record.key!!).long.toInt();val wanted=expected.getValue(key)
                check(record.offset==wanted.first && key%partitions==partition)
                check(record.value?.let { ByteBuffer.wrap(it).long }==wanted.second)
                record.value?.let { value -> check(value.size==template.size);for(i in 8 until value.size)check(value[i]==template[i]) }
                count++
            }
        } }
        check(count==expected.size)
    }

    private fun selectionPlan(source: DataSource,sql: String,job: CompactionJob): String=source.connection.use { connection ->
        connection.prepareStatement("EXPLAIN (ANALYZE,BUFFERS,WAL,TIMING OFF) $sql").use { statement ->
            statement.setInt(1,job.partition);statement.setLong(2,job.startOffset);statement.setLong(3,job.endOffset)
            statement.setInt(4,job.partition);statement.setLong(5,job.endOffset)
            statement.executeQuery().use { rows -> buildList<String> { while(rows.next())add(rows.getString(1)) }.joinToString("\n")+"\n" }
        }
    }

    private fun candidatePlan(source: DataSource,topic: Topic,job: CompactionJob): String=source.connection.use { connection ->
        connection.autoCommit=false
        try {
            val offsets=connection.createStatement().use { it.executeQuery("SELECT array_agg(record_offset ORDER BY record_offset) FROM jpgmq.compaction_candidates WHERE topic_id=${topic.id} AND job_id=${job.id}").use { rows -> rows.next();rows.getArray(1) } }
            try {
                connection.createStatement().use { it.executeUpdate("DELETE FROM jpgmq.compaction_candidates WHERE topic_id=${topic.id} AND job_id=${job.id}") }
                connection.prepareStatement("""
                    EXPLAIN (ANALYZE,BUFFERS,WAL) INSERT INTO jpgmq.compaction_candidates(topic_id,job_id,partition_id,record_offset,window_id)
                    SELECT ?,?,?,record_offset,? FROM unnest(?::bigint[]) AS record_offset
                """.trimIndent()).use { statement ->
                    statement.setLong(1,topic.id);statement.setLong(2,job.id);statement.setInt(3,job.partition);statement.setLong(4,job.window);statement.setArray(5,offsets)
                    statement.executeQuery().use { rows -> buildList<String> { while(rows.next())add(rows.getString(1)) }.joinToString("\n")+"\n" }
                }
            } finally { offsets.free() }
        } finally { connection.rollback() }
    }
    private fun walBytes(source: DataSource,start: String)=b.scalar(source,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$start'::pg_lsn)::bigint").toLong()
    private fun <T> transaction(source: DataSource,action: (Connection)->T): T=source.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } } catch(error: Throwable) { runCatching { connection.rollback() };throw error }
    }
}
