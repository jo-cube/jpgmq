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
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

object CompactionBenchmark {
    @JvmStatic
    fun main(args: Array<String>) {
        val keys = args.getOrNull(0)?.toInt() ?: 10000
        val trials = args.getOrNull(1)?.toInt() ?: 3
        require(keys >= 10000 && keys % 4 == 0 && trials > 0)
        val name = "jpgmq_bench_${UUID.randomUUID().toString().replace("-", "")}"
        val admin = source("postgres")
        admin.connection.use { sql(it,"CREATE DATABASE $name TEMPLATE template0") }
        val directory = Path.of("build/benchmarks/compaction")
        Files.createDirectories(directory)
        try {
            val ds = source(name)
            Jpgmq.initialize(ds)
            ds.connection.use { management -> ds.connection.use { physical ->
                val statements = AtomicInteger()
                var inputSql: String? = null
                var deleteSql: String? = null
                val leased = lease(ds,physical,statements) {
                    if (it.startsWith("WITH prefix")) inputSql=it
                    if (it.trimStart().startsWith("DELETE FROM jpgmq.compacted_")) deleteSql=it
                }
                val plans = StringBuilder()
                val settings = "JDK ${System.getProperty("java.version")}; " + query(management,"SELECT version()") + "\n" +
                    listOf("fsync","synchronous_commit","full_page_writes","shared_buffers").joinToString { "$it=${query(management,"SHOW $it")}" }
                Files.writeString(directory.resolve("environment.txt"),settings+"\n")
                println(settings)
                Files.newBufferedWriter(directory.resolve("costs.csv")).use { costs ->
                    Files.newBufferedWriter(directory.resolve("reads.csv")).use { reads ->
                        Files.newBufferedWriter(directory.resolve("interference.csv")).use { interference ->
                            costs.appendLine("base_keys,old_value_bytes,new_value_bytes,changes,trial,jobs,source_records,changed_keys,prepare_ms,apply_ms,total_ms,statements,wal_bytes,base_before,base_after,toast_bytes,inserted,updated,hot_updated,deleted,dead_estimate")
                            reads.appendLine("old_value_bytes,new_value_bytes,changes,trial,batch,records,records_per_sec,p50_ms,p95_ms,statements")
                            interference.appendLine("old_value_bytes,new_value_bytes,changes,trial,phase,batches,messages_per_sec,p50_ms,p95_ms,compaction_ms")
                            val cases = listOf(Triple(256,256,100),Triple(256,256,keys/2),Triple(8192,8192,100),Triple(8192,8192,keys/2),Triple(8192,256,keys/2))
                            for ((index,case) in cases.withIndex()) for (trial in 1..trials) {
                                val (oldBytes,newBytes,changes) = case
                                val topic = transaction(management) { Jpgmq.createTopic(it,TopicConfig("case_${index}_$trial",4,true,Duration.ofMillis(1))) }
                                val publisher = Publisher(leased,topic)
                                val random = java.util.Random(42)
                                fun value(bytes: Int) = ByteArray(bytes).also(random::nextBytes)
                                val old = value(oldBytes)
                                val replacement = value(newBytes)
                                for (start in 0 until keys step 256) publisher.publish((start until minOf(start+256,keys)).map { record(it,old) })
                                seal(management,topic,1)
                                while (Compaction.compact(leased,topic)!=null) { }
                                val delta = List(changes) { i ->
                                    val key = if (changes>100 && i>=changes*3/4) keys+i else (i*1009)%keys
                                    record(key,if(changes>100 && i in changes/2 until changes*3/4) null else replacement)
                                }
                                delta.chunked(256).forEach(publisher::publish)
                                seal(management,topic,2)
                                sql(management,"ANALYZE jpgmq.compacted_${topic.id};ANALYZE jpgmq.topic_${topic.id};ANALYZE jpgmq.compaction_candidates")
                                val beforeSize = query(management,"SELECT pg_total_relation_size('jpgmq.compacted_${topic.id}')")
                                sql(physical,"SELECT pg_stat_force_next_flush()")
                                sql(management,"SELECT pg_stat_reset_single_table_counters('jpgmq.compacted_${topic.id}'::regclass)")
                                val walBefore = query(management,"SELECT pg_current_wal_insert_lsn()::text")
                                statements.set(0)
                                var preparation = 0L
                                var application = 0L
                                var jobs = 0
                                var records = 0
                                var changed = 0
                                var representative: CompactionJob? = null
                                var lastJob: CompactionJob? = null
                                val begin = System.nanoTime()
                                while (true) {
                                    val preparing = System.nanoTime()
                                    val job = Compaction.prepare(leased,topic)
                                    preparation += System.nanoTime()-preparing
                                    if (job==null) break
                                    val applying = System.nanoTime()
                                    leased.connection.use { connection -> check(transaction(connection) { Compaction.publish(it,topic,job) }) }
                                    application += System.nanoTime()-applying
                                    if (representative==null) representative=job
                                    lastJob=job
                                    jobs++; records+=job.sourceRecords; changed+=job.keys
                                }
                                val elapsed = System.nanoTime()-begin
                                val queryCount = statements.get()
                                val wal = query(management,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$walBefore'::pg_lsn)")
                                sql(physical,"SELECT pg_stat_force_next_flush()")
                                sql(management,"SELECT pg_stat_clear_snapshot()")
                                val size = query(management,"SELECT pg_total_relation_size('jpgmq.compacted_${topic.id}')")
                                val toast = query(management,"SELECT pg_total_relation_size(reltoastrelid) FROM pg_class WHERE oid='jpgmq.compacted_${topic.id}'::regclass")
                                val stats = query(management,"SELECT n_tup_ins||','||n_tup_upd||','||n_tup_hot_upd||','||n_tup_del||','||n_dead_tup FROM pg_stat_user_tables WHERE relid='jpgmq.compacted_${topic.id}'::regclass")
                                val row = "$keys,$oldBytes,$newBytes,$changes,$trial,$jobs,$records,$changed,${ms(preparation)},${ms(application)},${ms(elapsed)},$queryCount,$wal,$beforeSize,$size,$toast,$stats"
                                costs.appendLine(row);costs.flush();println("compact,$row")
                                sql(management,"ANALYZE jpgmq.compacted_${topic.id}")
                                if (trial==1) {
                                    val job=checkNotNull(representative)
                                    management.prepareStatement("EXPLAIN (ANALYZE,BUFFERS) "+checkNotNull(inputSql)).use { statement ->
                                        statement.setInt(1,job.partition);statement.setLong(2,job.startOffset);statement.setLong(3,job.endOffset)
                                        statement.setInt(4,job.partition);statement.setLong(5,job.endOffset)
                                        statement.executeQuery().use { result ->
                                            plans.appendLine("\npreparation value=$oldBytes replacement=$newBytes changes=$changes")
                                            while(result.next()) plans.appendLine(result.getString(1))
                                        }
                                    }
                                    management.autoCommit=false
                                    try {
                                        management.prepareStatement("EXPLAIN (ANALYZE,BUFFERS,WAL) "+checkNotNull(deleteSql)).use { statement ->
                                            statement.setLong(1,topic.id);statement.setLong(2,checkNotNull(lastJob).id)
                                            statement.executeQuery().use { result ->
                                                plans.appendLine("\nactual publication DELETE (rolled back) value=$oldBytes changes=$changes")
                                                while(result.next()) plans.appendLine(result.getString(1))
                                            }
                                        }
                                    } finally { management.rollback();management.autoCommit=true }
                                    management.prepareStatement("EXPLAIN (ANALYZE,BUFFERS) "+readSql(topic.id,true)).use { statement ->
                                        bind(statement,32)
                                        statement.executeQuery().use { result ->
                                            plans.appendLine("\nvalue=$oldBytes replacement=$newBytes changes=$changes")
                                            while(result.next()) plans.appendLine(result.getString(1))
                                        }
                                    }
                                }
                                for (batch in listOf(32,256,1024)) {
                                    statements.set(0)
                                    val times = ArrayList<Long>()
                                    var count = 0L
                                    val start = System.nanoTime()
                                    PartitionReader(leased,topic).use { reader ->
                                        for (partition in 0..3) {
                                            var cursor = 0L
                                            while(true) {
                                                val before = System.nanoTime()
                                                val result = reader.read(partition,cursor,ReadLimits(batch,8L*1024*1024))
                                                times.add(System.nanoTime()-before)
                                                if (result.records.isEmpty()) break
                                                count+=result.records.size;cursor=result.nextOffset
                                            }
                                        }
                                    }
                                    val duration=System.nanoTime()-start
                                    val result="$oldBytes,$newBytes,$changes,$trial,$batch,$count,${format(count*1e9/duration)},${percentile(times,.5)},${percentile(times,.95)},${statements.get()}"
                                    reads.appendLine(result);reads.flush();println("read,$result")
                                }
                                if (trial==1) {
                                    ds.connection.use { producerConnection ->
                                        val background = Publisher(lease(ds,producerConnection,AtomicInteger()),topic)
                                        val inputs = List(64) { record(keys*10+it,replacement) }
                                        val baseline = ArrayList<Long>()
                                        val stopAt=System.nanoTime()+TimeUnit.SECONDS.toNanos(1)
                                        do { val start=System.nanoTime();background.publish(inputs);baseline.add(System.nanoTime()-start) } while(System.nanoTime()<stopAt)
                                        interference.appendLine("$oldBytes,$newBytes,$changes,$trial,idle,${baseline.size},${format(baseline.size*64e9/baseline.sum())},${percentile(baseline,.5)},${percentile(baseline,.95)},0")
                                        // Drain the baseline's log before constructing the measured concurrent delta.
                                        seal(management,topic,3)
                                        while (Compaction.compact(leased,topic)!=null) { }
                                        delta.chunked(256).forEach(publisher::publish)
                                        seal(management,topic,4)
                                        val running=AtomicBoolean(true)
                                        val entered=CountDownLatch(1)
                                        Executors.newSingleThreadExecutor().use { worker ->
                                            val writes=worker.submit<List<Long>> {
                                                val times=ArrayList<Long>()
                                                while(running.get()) {
                                                    val start=System.nanoTime();background.publish(inputs);times.add(System.nanoTime()-start);entered.countDown()
                                                }
                                                times
                                            }
                                            check(entered.await(10,TimeUnit.SECONDS))
                                            val start=System.nanoTime()
                                            try { while(Compaction.compact(leased,topic)!=null) { } } finally { running.set(false) }
                                            val duration=System.nanoTime()-start
                                            val times=writes.get(30,TimeUnit.SECONDS)
                                            interference.appendLine("$oldBytes,$newBytes,$changes,$trial,compacting,${times.size},${format(times.size*64e9/times.sum())},${percentile(times,.5)},${percentile(times,.95)},${ms(duration)}")
                                            interference.flush()
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
                Files.writeString(directory.resolve("plans.txt"),plans.toString())
            } }
        } finally { admin.connection.use { sql(it,"DROP DATABASE $name WITH (FORCE)") } }
    }

    private fun record(key: Int,value: ByteArray?) = PublishRecord(value,ByteBuffer.allocate(8).putLong(key.toLong()).array(),partition=key%4)
    private fun bind(statement: PreparedStatement,batch: Int) {
        statement.setInt(1,0);statement.setLong(2,0);statement.setInt(3,batch);statement.setInt(4,0);statement.setLong(5,8L*1024*1024);statement.setBoolean(6,true)
    }
    private fun seal(connection: Connection,topic: Topic,window: Long) {
        transaction(connection) { StorageWindows.provision(it,topic,window) }
        transaction(connection) { StorageWindows.activate(it,topic,window) }
        sql(connection,"UPDATE jpgmq.storage_windows SET sealed_at=clock_timestamp()-interval '2 hours' WHERE topic_id=${topic.id} AND state='sealed'")
    }
    private fun <T> transaction(connection: Connection,action: (Connection)->T): T {
        connection.transactionIsolation=Connection.TRANSACTION_READ_COMMITTED
        connection.autoCommit=false
        try { return action(connection).also { connection.commit() } }
        catch(error: Throwable) { try { connection.rollback() } catch(rollback: Throwable) { error.addSuppressed(rollback) };throw error }
        finally { connection.autoCommit=true }
    }
    private fun lease(delegate: DataSource,physical: Connection,count: AtomicInteger, observe: (String)->Unit = {}): DataSource = object : DataSource by delegate {
        override fun getConnection(): Connection = Proxy.newProxyInstance(Connection::class.java.classLoader,arrayOf(Connection::class.java)) { _,method,args ->
            if (method.name=="close") {
                if (!physical.autoCommit) { physical.rollback(); physical.autoCommit=true }
                null
            } else {
                if (method.name=="prepareStatement" || method.name=="createStatement") count.incrementAndGet()
                if (method.name=="prepareStatement") observe(args!![0] as String)
                try { method.invoke(physical,*(args?:emptyArray())) } catch(error: InvocationTargetException) { throw error.targetException }
            }
        } as Connection
    }
    private fun source(database: String) = PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1"));setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt()?:55432))
        databaseName=database;user="postgres";password="jpgmq-test";connectTimeout=5;socketTimeout=30
    }
    private fun sql(connection: Connection,sql: String) { connection.createStatement().use { it.execute(sql) } }
    private fun query(connection: Connection,sql: String): String = connection.createStatement().use { it.executeQuery(sql).use { rows -> check(rows.next());rows.getString(1) } }
    private fun ms(nanos: Long) = format(nanos/1e6)
    private fun format(value: Double) = String.format(Locale.ROOT,"%.3f",value)
    private fun percentile(times: List<Long>,fraction: Double): String = ms(times.sorted()[((times.size-1)*fraction).toInt()])
}
