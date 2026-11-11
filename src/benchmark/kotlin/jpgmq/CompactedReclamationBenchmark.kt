package jpgmq

import org.postgresql.ds.PGSimpleDataSource
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.Locale
import java.util.UUID
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import javax.sql.DataSource

object CompactedReclamationBenchmark {
    @JvmStatic
    fun main(args: Array<String>) {
        val seconds=args.getOrNull(0)?.toInt()?:1
        val trials=args.getOrNull(1)?.toInt()?:3
        require(seconds>0 && trials>0)
        val directory=Path.of("build/benchmarks/compacted-reclamation")
        Files.createDirectories(directory)
        val plans=StringBuilder()
        Files.newBufferedWriter(directory.resolve("maintenance.csv")).use { costs ->
            Files.newBufferedWriter(directory.resolve("reads.csv")).use { reads ->
                Files.newBufferedWriter(directory.resolve("publishing.csv")).use { writes ->
                    costs.appendLine("partitions,windows,value_bytes,trial,windows_removed,total_ms,p50_ms,p95_ms,wal_bytes,bytes_before,bytes_after,metadata_bytes_before,metadata_bytes_after,window_rows,end_rows,children_before,children_after,base_deletes_delta,dead_before_vacuum,vacuum_ms,vacuum_wal,bytes_after_vacuum")
                    reads.appendLine("partitions,windows,value_bytes,trial,phase,batch,records,records_per_sec,p50_ms,p95_ms")
                    writes.appendLine("partitions,windows,value_bytes,phase,batches,messages_per_sec,p50_ms,p95_ms,parent_locks")
                    for ((partitions,windows,bytes) in listOf(Triple(4,4,256),Triple(4,12,256),Triple(4,4,8192),Triple(64,12,256))) for (trial in 1..trials) {
                        val name="jpgmq_bench_${UUID.randomUUID().toString().replace("-","")}"
                        val admin=source("postgres")
                        admin.connection.use { sql(it,"CREATE DATABASE $name TEMPLATE template0") }
                        try {
                            val ds=source(name)
                            Jpgmq.initialize(ds)
                            ds.connection.use { monitor -> ds.connection.use { physical ->
                                val leased=lease(ds,physical)
                                val topic=transaction(monitor) { Jpgmq.createTopic(it,TopicConfig("state",partitions,true,Duration.ofMillis(1))) }
                                val publisher=Publisher(leased,topic)
                                if (trial==1 && bytes==256 && windows==4) Files.writeString(directory.resolve("environment.txt"),
                                    "JDK ${System.getProperty("java.version")}; ${query(monitor,"SELECT version()")}\n"+
                                        listOf("fsync","synchronous_commit","full_page_writes","shared_buffers").joinToString { "$it=${query(monitor,"SHOW $it")}" }+"\n")
                                val payload=ByteArray(bytes).also { java.util.Random(42).nextBytes(it) }
                                fun record(key: Int,value: ByteArray?) = PublishRecord(value,ByteBuffer.allocate(8).putLong(key.toLong()).array(),partition=key%partitions)
                                publisher.publish(record(8192,payload)) // A live representative in the first window, never updated.
                                for (window in 1..windows) {
                                    for (start in 0 until 8192 step 256) publisher.publish((start until start+256).map { i ->
                                        val key=i%4096
                                        record(key,if(window==windows && i>=4096 && key%8==0) null else payload)
                                    })
                                    rotate(monitor,topic,window.toLong())
                                    while(Compaction.compact(leased,topic)!=null) { }
                                }
                                sql(monitor,"ANALYZE jpgmq.compacted_${topic.id};ANALYZE jpgmq.topic_${topic.id};ANALYZE jpgmq.storage_windows;ANALYZE jpgmq.window_partition_ends;ANALYZE jpgmq.compaction_frontiers")
                                fun totalBytes() = query(monitor,"""
                                    SELECT pg_total_relation_size('jpgmq.compacted_${topic.id}')+coalesce(sum(pg_total_relation_size(c.oid)),0)
                                    FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace
                                    WHERE n.nspname='jpgmq' AND c.relkind='r' AND c.relname ~ '^topic_${topic.id}_w[0-9]+${'$'}'
                                """.trimIndent()).toLong()
                                fun metadataBytes() = query(monitor,"SELECT sum(pg_total_relation_size(c)) FROM unnest(ARRAY['jpgmq.storage_windows'::regclass,'jpgmq.window_partition_ends'::regclass,'jpgmq.compaction_state'::regclass,'jpgmq.compaction_candidates'::regclass,'jpgmq.compaction_frontiers'::regclass]) c")
                                fun children() = query(monitor,"SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass")
                                fun readPhase(phase: String) {
                                    for (batch in listOf(32,256,1024)) {
                                        var count=0L
                                        val times=ArrayList<Long>()
                                        val start=System.nanoTime()
                                        PartitionReader(leased,topic).use { reader ->
                                            do {
                                                var pass=0
                                                for (partition in 0 until partitions) {
                                                    var cursor=0L
                                                    while(true) {
                                                        val before=System.nanoTime()
                                                        val result=reader.read(partition,cursor,ReadLimits(batch,8L*1024*1024))
                                                        times.add(System.nanoTime()-before)
                                                        if(result.records.isEmpty())break
                                                        count+=result.records.size;pass+=result.records.size;cursor=result.nextOffset
                                                    }
                                                }
                                                check(pass==4097)
                                            } while(System.nanoTime()-start<TimeUnit.SECONDS.toNanos(seconds.toLong()))
                                        }
                                        val elapsed=System.nanoTime()-start
                                        val row="$partitions,$windows,$bytes,$trial,$phase,$batch,$count,${format(count*1e9/elapsed)},${percentile(times,.5)},${percentile(times,.95)}"
                                        reads.appendLine(row);reads.flush();println("read,$row")
                                    }
                                    if(trial==1 && partitions==4 && windows==12) monitor.prepareStatement("EXPLAIN (ANALYZE,BUFFERS) "+readSql(topic.id,true)).use { statement ->
                                        bind(statement)
                                        statement.executeQuery().use { rows ->
                                            plans.appendLine("\ncombined read phase=$phase value=$bytes windows=$windows")
                                            while(rows.next())plans.appendLine(rows.getString(1))
                                        }
                                    }
                                }
                                readPhase("before")
                                if(trial==1 && partitions==64) {
                                    val plan=queryLines(monitor,"""
                                        EXPLAIN (ANALYZE,BUFFERS) SELECT count(*),bool_and(f.next_offset>=e.next_offset)
                                        FROM jpgmq.window_partition_ends e JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)
                                        WHERE e.topic_id=${topic.id} AND e.window_id=0
                                    """.trimIndent())
                                    plans.appendLine("\neligibility 64 logical partitions\n"+plan.joinToString("\n"))
                                }
                                val sizeBefore=totalBytes();val metaBefore=metadataBytes();val childBefore=children()
                                sql(physical,"SELECT pg_stat_force_next_flush()")
                                sql(monitor,"SELECT pg_stat_clear_snapshot()")
                                val deletes=query(monitor,"SELECT n_tup_del FROM pg_stat_user_tables WHERE relid='jpgmq.compacted_${topic.id}'::regclass").toLong()
                                val walBefore=query(monitor,"SELECT pg_current_wal_insert_lsn()::text")
                                val times=ArrayList<Long>()
                                val start=System.nanoTime()
                                repeat(windows) {
                                    val before=System.nanoTime();check(Retention.reclaim(ds,topic));times.add(System.nanoTime()-before)
                                }
                                val elapsed=System.nanoTime()-start
                                val wal=query(monitor,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$walBefore'::pg_lsn)")
                                check(!Retention.reclaim(ds,topic))
                                val sizeAfter=totalBytes();val metaAfter=metadataBytes();val childAfter=children()
                                check(childAfter=="1" && sizeAfter<sizeBefore)
                                sql(physical,"SELECT pg_stat_force_next_flush()")
                                sql(monitor,"SELECT pg_stat_clear_snapshot()")
                                val deleteDelta=query(monitor,"SELECT n_tup_del FROM pg_stat_user_tables WHERE relid='jpgmq.compacted_${topic.id}'::regclass").toLong()-deletes
                                check(deleteDelta==0L)
                                check(query(monitor,"SELECT count(*) FROM jpgmq.replay_floors WHERE next_offset<>0")=="0")
                                val windowRows=query(monitor,"SELECT count(*) FROM jpgmq.storage_windows")
                                val endRows=query(monitor,"SELECT count(*) FROM jpgmq.window_partition_ends")
                                readPhase("after")
                                val dead=query(monitor,"SELECT n_dead_tup FROM pg_stat_user_tables WHERE relid='jpgmq.compacted_${topic.id}'::regclass")
                                val vacuumWal=query(monitor,"SELECT pg_current_wal_insert_lsn()::text")
                                val vacuumStart=System.nanoTime();sql(monitor,"VACUUM (ANALYZE) jpgmq.compacted_${topic.id}");val vacuumTime=System.nanoTime()-vacuumStart
                                val vacuumBytes=query(monitor,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$vacuumWal'::pg_lsn)")
                                val row="$partitions,$windows,$bytes,$trial,${times.size},${ms(elapsed)},${percentile(times,.5)},${percentile(times,.95)},$wal,$sizeBefore,$sizeAfter,$metaBefore,$metaAfter,$windowRows,$endRows,$childBefore,$childAfter,$deleteDelta,$dead,${ms(vacuumTime)},$vacuumBytes,${totalBytes()}"
                                costs.appendLine(row);costs.flush();println("maintenance,$row")
                                if(trial==1 && partitions==4) {
                                    publisher.publish(List(256) { record(it,payload) })
                                    rotate(monitor,topic,windows+1L)
                                    while(Compaction.compact(leased,topic)!=null) { }
                                    val inputs=List(64) { record(it,payload) }
                                    fun publishing(phase: String,locks: String) {
                                        val times=ArrayList<Long>()
                                        val start=System.nanoTime()
                                        do { val before=System.nanoTime();publisher.publish(inputs);times.add(System.nanoTime()-before) }
                                        while(System.nanoTime()-start<TimeUnit.SECONDS.toNanos(seconds.toLong()))
                                        val elapsed=System.nanoTime()-start
                                        writes.appendLine("$partitions,$windows,$bytes,$phase,${times.size},${format(times.size*64e9/elapsed)},${percentile(times,.5)},${percentile(times,.95)},$locks")
                                        writes.flush()
                                    }
                                    publishing("idle","")
                                    monitor.autoCommit=false;sql(monitor,"SELECT count(*) FROM jpgmq.topic_${topic.id}")
                                    val named=object : DataSource by ds {
                                        override fun getConnection(): Connection = ds.connection.apply { sql(this,"SET application_name='reclamation-benchmark'") }
                                    }
                                    Executors.newSingleThreadExecutor().use { worker ->
                                        val cleanup=worker.submit<Boolean> { Retention.reclaim(named,topic) }
                                        try {
                                            val until=System.nanoTime()+TimeUnit.SECONDS.toNanos(10)
                                            while(query(physical,"SELECT count(*) FROM pg_inherits WHERE inhparent='jpgmq.topic_${topic.id}'::regclass AND inhdetachpending")=="0") check(System.nanoTime()<until)
                                            val locks=queryLines(physical,"SELECT DISTINCT mode FROM pg_locks l JOIN pg_stat_activity a ON a.pid=l.pid WHERE a.application_name='reclamation-benchmark' AND a.datname=current_database() AND l.relation='jpgmq.topic_${topic.id}'::regclass ORDER BY mode").joinToString(";")
                                            check(!locks.contains("AccessExclusiveLock"))
                                            publishing("pending-detach",locks)
                                            monitor.rollback();monitor.autoCommit=true
                                            check(cleanup.get(30,TimeUnit.SECONDS))
                                        } finally { if(!monitor.autoCommit)monitor.rollback();monitor.autoCommit=true }
                                    }
                                }
                            } }
                        } finally { admin.connection.use { sql(it,"DROP DATABASE $name WITH (FORCE)") } }
                    }
                }
            }
        }
        Files.writeString(directory.resolve("plans.txt"),plans.toString())
    }

    private fun rotate(connection: Connection,topic: Topic,window: Long) {
        transaction(connection) { StorageWindows.provision(it,topic,window) };transaction(connection) { StorageWindows.activate(it,topic,window) }
        sql(connection,"UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='sealed'")
    }
    private fun bind(statement: PreparedStatement) {
        statement.setInt(1,0);statement.setLong(2,0);statement.setInt(3,256);statement.setInt(4,0);statement.setLong(5,8L*1024*1024);statement.setBoolean(6,true)
    }
    private fun <T> transaction(connection: Connection,action: (Connection)->T): T {
        connection.transactionIsolation=Connection.TRANSACTION_READ_COMMITTED;connection.autoCommit=false
        try { return action(connection).also { connection.commit() } }
        catch(error: Throwable) { try { connection.rollback() } catch(rollback: Throwable) { error.addSuppressed(rollback) };throw error }
        finally { connection.autoCommit=true }
    }
    private fun lease(delegate: DataSource,physical: Connection): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection = Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args ->
            if(method.name=="close") { if(!physical.autoCommit) { physical.rollback();physical.autoCommit=true };null }
            else try { method.invoke(physical,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
        } as Connection
    }
    private fun source(database: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1"));setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt()?:55432));databaseName=database
        user="postgres";password="jpgmq-test";connectTimeout=5;socketTimeout=30
    }
    private fun sql(connection: Connection,sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection,sql: String) = queryLines(connection,sql).single()
    private fun queryLines(connection: Connection,sql: String): List<String> = connection.createStatement().use { it.executeQuery(sql).use { rows -> buildList { while(rows.next())add(rows.getString(1)) } } }
    private fun format(value: Double) = String.format(Locale.ROOT,"%.3f",value)
    private fun ms(nanos: Long) = format(nanos/1e6)
    private fun percentile(times: List<Long>,fraction: Double) = ms(times.sorted()[((times.size-1)*fraction).toInt()])
}
