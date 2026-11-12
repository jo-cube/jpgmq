package jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import com.zaxxer.hikari.metrics.IMetricsTracker
import com.zaxxer.hikari.metrics.MetricsTrackerFactory
import io.opentelemetry.api.GlobalOpenTelemetry
import io.opentelemetry.sdk.OpenTelemetrySdk
import io.opentelemetry.sdk.metrics.SdkMeterProvider
import io.opentelemetry.sdk.testing.exporter.InMemoryMetricReader
import io.opentelemetry.sdk.trace.SdkTracerProvider
import io.opentelemetry.sdk.trace.samplers.Sampler
import kotlinx.coroutines.*
import java.lang.management.ManagementFactory
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.sql.PreparedStatement
import java.time.Duration
import java.util.BitSet
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.locks.LockSupport
import javax.sql.DataSource

// Fixed, write-capped operating points. No production scheduling or retry protocol lives here.
object AcceptanceBenchmark {
    private data class Case(val name: String, val bytes: Int, val async: Boolean, val records: Int,
                            val seconds: Int = 10, val rate: Int = 0, val maintenance: Boolean = false, val compacted: Boolean = false, val readRecords: Int = 256, val pollWaitMillis: Long = 10)
    private const val partitions = 8
    private const val writers = 2
    private const val batchSize = 256
    private val directory = Path.of("build/acceptance")

    @JvmStatic fun main(args: Array<String>) = runBlocking<Unit> {
        if(args.firstOrNull()=="storage") { StorageAmplificationBenchmark.run(args.drop(1)); return@runBlocking }
        if(args.firstOrNull()=="steady") { SustainedBenchmark.run(args.drop(1)); return@runBlocking }
        val profile = args.singleOrNull() ?: "calibrate"
        val cases = when (profile) {
            "calibrate" -> listOf(Case("calibrate-sync",256,false,4096), Case("calibrate-async",256,true,4096))
            "capacity" -> listOf(Case("sync-256",256,false,120000),Case("sync-1024",1024,false,60000),
                Case("async-1024",1024,true,60000),Case("async-8192",8192,true,10000))
            "default-poll" -> listOf(Case("keyed-default-poll",1024,true,30000,20,1500,true,true,pollWaitMillis=100))
            "read-batch" -> listOf(Case("async-1024-read1024",1024,true,60000,readRecords=1024))
            "maintenance" -> listOf(Case("large-paced-baseline",8192,true,19800,11,1800),
                Case("large-paced-maintenance",8192,true,19800,11,1800,true))
            "soak" -> listOf(Case("keyed-soak",1024,true,180000,120,1500,true,true))
            else -> error("Use calibrate, capacity, read-batch, default-poll, maintenance, or soak.")
        }
        Files.createDirectories(directory)
        // One bounded JVM warmup, excluded from all case measurements.
        run(Case("warmup",256,true,32768))
        cases.forEach { case ->
            val result = run(case)
            Files.writeString(directory.resolve("${case.name}.json"), json(result)+"\n")
            println("ACCEPTANCE "+json(result))
        }
    }

    private suspend fun run(case: Case): Map<String,Any?> = coroutineScope {
        BenchmarkDatabase().use { database ->
            val acquisition = Timings(100000)
            val usage = Timings(100000)
            val timeouts = AtomicInteger()
            val config = HikariConfig().apply {
                dataSource = database.source.apply { tcpKeepAlive = true }
                maximumPoolSize = 12; minimumIdle = 12; connectionTimeout = 2000; validationTimeout = 1000
                maxLifetime = 0; keepaliveTime = 0; poolName = "acceptance-${case.name}"
                metricsTrackerFactory = MetricsTrackerFactory { _, _ -> object : IMetricsTracker {
                    override fun recordConnectionUsageMillis(elapsedBorrowedMillis: Long) { usage.add(elapsedBorrowedMillis*1_000_000) }
                    override fun recordConnectionTimeout() { timeouts.incrementAndGet() }
                } }
            }
            HikariDataSource(config).use { pool ->
                Jpgmq.initialize(pool)
                // Fill the fixed pool before timing; no repeated connection establishment in normal work.
                List(12) { pool.connection }.forEach(Connection::close)
                val topic = pool.connection.use { connection ->
                    connection.autoCommit = false
                    Jpgmq.createTopic(connection,TopicConfig("acceptance",partitions,case.compacted,Duration.ofSeconds(5)))
                        .also { connection.commit() }
                }
                val metricReader = InMemoryMetricReader.create()
                val sdk = OpenTelemetrySdk.builder()
                    .setMeterProvider(SdkMeterProvider.builder().registerMetricReader(metricReader).build())
                    .setTracerProvider(SdkTracerProvider.builder().setSampler(Sampler.alwaysOff()).build()).build()
                GlobalOpenTelemetry.resetForTest(); GlobalOpenTelemetry.set(sdk)
                val measured=MeasuredSource(pool,acquisition)
                val producerSql = CountedSource(measured); val consumerSql = CountedSource(measured); val maintenanceSql = CountedSource(measured)
                val group = GroupConfig("acceptance",InitialOffset.EARLIEST)
                val consumers = MutableList(2) { Consumer(consumerSql,topic,group) }
                consumers.forEach { check(it.poll(wait=Duration.ZERO).records.isEmpty()) }
                val jobs = ArrayList<Job>()
                val maintainers = if(case.maintenance) MutableList(2) { Jpgmq.start(maintenanceSql) } else mutableListOf()
                try {
                    val submitted = java.util.concurrent.atomic.AtomicLongArray(case.records)
                    val publishedOffsets = LongArray(case.records) { -1 }
                    val deliveredOffsets = LongArray(case.records) { -1 }
                    val latencies = LongArray(case.records)
                    val seen = BitSet(case.records)
                    val offered = AtomicInteger(); val published = AtomicInteger(); val received = AtomicInteger(); val acknowledged = AtomicInteger()
                    val stale = AtomicInteger(); val stop = AtomicBoolean(); val producerDone = AtomicBoolean()
                    val producerEnd = AtomicLong(); val ackEnd = AtomicLong()
                    val restart = AtomicBoolean(); val restarted = AtomicBoolean()
                    val template = ByteArray(case.bytes).also(java.util.Random(42)::nextBytes)
                    val perWriter = case.records/writers
                    val gate = CompletableDeferred<Unit>()
                    val samples = ArrayList<Map<String,Any?>>()
                    val walStart = scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                    val before = storage(pool)
                    val allocated = allocated(); val gc = gcMillis()
                    acquisition.clear(); usage.clear();measured.peak.set(0)
                    val start = System.nanoTime()
                    val consume = consumers.indices.map { index -> async(Dispatchers.IO) {
                        gate.await()
                        var consumer = consumers[index]
                        var last = LongArray(partitions) { -1 }
                        while(!stop.get()) {
                            currentCoroutineContext().ensureActive()
                            if(!case.compacted && producerDone.get() && acknowledged.get()==published.get())break
                            if(index==0 && restart.compareAndSet(true,false)) {
                                consumer.close()
                                consumer = Consumer(consumerSql,topic,group); consumers[index] = consumer
                                last = LongArray(partitions) { -1 }; restarted.set(true)
                            }
                            val delivery = consumer.poll(case.readRecords,1024*1024,Duration.ofMillis(case.pollWaitMillis))
                            received.addAndGet(delivery.records.size)
                            for(record in delivery.records) {
                                val id = ByteBuffer.wrap(record.headers.first { it.name=="id" }.value).long.toInt()
                                check(id in 0 until case.records && submitted[id]!=0L)
                                check(record.partition==partition(case,id,perWriter))
                                check(record.offset>last[record.partition]) { "Nonincreasing delivery ${record.partition}:${record.offset}" }
                                last[record.partition]=record.offset
                                if(isTombstone(case,id,perWriter)) check(record.value==null) else {
                                    val value = checkNotNull(record.value)
                                    check(value.size==case.bytes && ByteBuffer.wrap(value).long==id.toLong())
                                    for(i in 8 until value.size) check(value[i]==template[i]) { "Corrupt payload $id" }
                                }
                            }
                            try { consumer.commit(delivery) }
                            catch(_: OwnershipLostException) { stale.incrementAndGet(); last=LongArray(partitions) { -1 }; continue }
                            if(delivery.records.isNotEmpty()) {
                                val now = System.nanoTime(); ackEnd.set(now)
                                synchronized(seen) { delivery.records.forEach { record ->
                                    val id=ByteBuffer.wrap(record.headers.first { it.name=="id" }.value).long.toInt()
                                    check(!seen[id]) { "Duplicate durable acknowledgment of record $id" }
                                    seen.set(id); deliveredOffsets[id]=record.offset; latencies[id]=now-submitted[id]
                                } }
                                acknowledged.addAndGet(delivery.records.size)
                            }
                        }
                    } }.also { jobs.addAll(it) }
                    val produce = (0 until writers).map { writer -> async(Dispatchers.IO) {
                        gate.await()
                        val publisher = Publisher(producerSql,topic)
                        val async = if(case.async) AsyncPublisher(producerSql,topic,AsyncPublisherConfig(maxBatchRecords=batchSize)) else null
                        val pending = ArrayDeque<Pair<Int,PendingPublication>>()
                        var sequence = 0
                        val last = LongArray(partitions) { -1 }
                        fun result(id: Int, position: PublishedRecord) {
                            check(position.partition==partition(case,id,perWriter))
                            check(position.offset>last[position.partition]); last[position.partition]=position.offset
                            publishedOffsets[id]=position.offset; published.incrementAndGet()
                        }
                        suspend fun receipt() { val (id,value)=pending.removeFirst(); result(id,value.await()) }
                        try {
                            while(sequence<perWriter && System.nanoTime()-start<case.seconds*1_000_000_000L) {
                                currentCoroutineContext().ensureActive()
                                val count = if(case.async)1 else minOf(batchSize,perWriter-sequence)
                                val input = ArrayList<PublishRecord>(count)
                                val ids = ArrayList<Int>(count)
                                repeat(count) {
                                    val id = writer*perWriter+sequence
                                    val scheduled = if(case.rate>0)start+sequence*writers*1_000_000_000L/case.rate else System.nanoTime()
                                    if(case.rate>0) while(System.nanoTime()<scheduled) LockSupport.parkNanos(scheduled-System.nanoTime())
                                    submitted[id]=scheduled; offered.incrementAndGet()
                                    val value = if(isTombstone(case,id,perWriter))null else template.copyOf().also { ByteBuffer.wrap(it).putLong(id.toLong()) }
                                    val key = if(case.compacted)sequence%512 else id
                                    input.add(PublishRecord(value,ByteBuffer.allocate(8).putLong(key.toLong()).array(),
                                        listOf(Header("id",ByteBuffer.allocate(8).putLong(id.toLong()).array())),partition(case,id,perWriter)))
                                    ids.add(id); sequence++
                                }
                                if(async!=null) {
                                    pending.addLast(ids.single() to async.submit(input.single()))
                                    while(pending.isNotEmpty() && (pending.first().second.isCompleted || pending.size>=4096)) receipt()
                                } else publisher.publish(input).forEachIndexed { i,value -> result(ids[i],value) }
                            }
                            async?.shutdown()
                            while(pending.isNotEmpty())receipt()
                        } finally { async?.close() }
                    } }.also { jobs.addAll(it) }
                    gate.complete(Unit)
                    val allProducers = async { produce.awaitAll(); producerEnd.set(System.nanoTime()); producerDone.set(true) }.also(jobs::add)
                    var maximumBacklog = 0L; var peakConnections = 0; var peakWaiting = 0; var peakHeap=0L
                    var maintainerRestarted=false
                    var retiredMaintenancePasses=0L
                    var resource=before
                    val deadline=start+(case.seconds+35L)*1_000_000_000
                    try {
                        while(true) {
                            val elapsed=(System.nanoTime()-start)/1e9
                            val positions=positions(pool,topic)
                            val backlog=positions.sumOf { it[1]-it[2] }
                            maximumBacklog=maxOf(maximumBacklog,backlog)
                            val active=pool.hikariPoolMXBean.activeConnections; val waiting=pool.hikariPoolMXBean.threadsAwaitingConnection
                            val heap=ManagementFactory.getMemoryMXBean().heapMemoryUsage.used
                            peakConnections=maxOf(peakConnections,active);peakWaiting=maxOf(peakWaiting,waiting);peakHeap=maxOf(peakHeap,heap)
                            if(samples.size%10==0)resource=storage(pool)
                            val wal=scalar(pool,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$walStart'::pg_lsn)::bigint").toLong()
                            check(wal<1024L*1024*1024 && (resource["total_bytes"] as Long)<256L*1024*1024) { "Write/storage guard exceeded" }
                            val sample=linkedMapOf<String,Any?>("seconds" to elapsed,"offered" to offered.get(),"confirmed_published" to published.get(),
                                "received" to received.get(),"acknowledged" to acknowledged.get(),"backlog" to backlog,"positions" to positions,
                                "active_connections" to active,"pool_waiters" to waiting,"heap_bytes" to heap,"jvm_threads" to ManagementFactory.getThreadMXBean().threadCount,
                                "wal_bytes" to wal,"maintenance_passes" to retiredMaintenancePasses+maintainers.sumOf { it.completedTasks },"storage" to resource)
                            samples.add(sample)
                            if(case.seconds>=60 && elapsed>=45 && !restarted.get())restart.set(true)
                            if(case.seconds>=60 && elapsed>=60 && !maintainerRestarted) {
                                maintainers[0].close();retiredMaintenancePasses+=maintainers[0].completedTasks; maintainers[0]=Jpgmq.start(maintenanceSql);maintainerRestarted=true
                            }
                            maintainers.forEach { check(it.lastFailure==null) { "Maintenance failure: ${it.lastFailure}" } }
                            if(producerDone.get() && backlog==0L)break
                            check(System.nanoTime()<deadline) { "Acknowledgments did not drain" }
                            delay(if(case.seconds>=60)1000 else 100)
                        }
                        allProducers.await()
                    } finally { stop.set(true); consume.awaitAll() }
                    consumers.forEach(Consumer::close)
                    // Observe natural scheduler/vacuum progress, without timestamp aging or forced rotations/vacuum.
                    if(case.maintenance) {
                        repeat(if(case.compacted)15 else 10) { tick ->
                            delay(1000)
                            if(tick%5==4)samples.add(mapOf("phase" to "quiet","seconds" to (System.nanoTime()-start)/1e9,
                                "storage" to storage(pool),"positions" to positions(pool,topic),"heap_bytes" to ManagementFactory.getMemoryMXBean().heapMemoryUsage.used))
                        }
                    }
                    val finalPositions=positions(pool,topic)
                    check(finalPositions.all { it[1]==it[2] }) { "Durable progress does not reach committed heads" }
                    check(offered.get()==published.get()) { "Accepted input lost" }
                    if(!case.compacted)check(acknowledged.get()==published.get())
                    repeat(case.records) { id ->
                        if(seen[id])check(deliveredOffsets[id]==publishedOffsets[id]) { "Wrong acknowledged identity $id" }
                        if(publishedOffsets[id]>=0 && !case.compacted)check(seen[id])
                    }
                    if(case.compacted) verifyState(pool,topic,case,perWriter,publishedOffsets)
                    val metrics=metricReader.collectAllMetrics()
                    val batches=metrics.firstOrNull { it.name=="jpgmq.producer.batch.records" }?.histogramData?.points.orEmpty()
                    val batchBytes=metrics.firstOrNull { it.name=="jpgmq.producer.batch.bytes" }?.histogramData?.points.orEmpty()
                    val end=maxOf(producerEnd.get(),ackEnd.get())
                    val seconds=(end-start)/1e9
                    val observed=latencies.filter { it>0 }.sorted()
                    fun pct(q: Double)=if(observed.isEmpty())0.0 else observed[((observed.size-1)*q).toInt()]/1e6
                    val result=linkedMapOf<String,Any?>("case" to case.name,"payload_bytes" to case.bytes,"compacted" to case.compacted,
                        "poll_wait_ms" to case.pollWaitMillis,"poll_max_records" to case.readRecords,"producers" to writers,"consumers" to consumers.size,"partitions" to partitions,"pool_size" to 12,
                        "requested_records_per_second" to case.rate,"offered" to offered.get(),"published" to published.get(),
                        "received" to received.get(),"acknowledged" to acknowledged.get(),"stale_batches" to stale.get(),
                        "publish_seconds" to (producerEnd.get()-start)/1e9,"end_to_end_seconds" to seconds,
                        "offered_per_second" to offered.get()*1e9/(producerEnd.get()-start),
                        "published_per_second" to published.get()*1e9/(producerEnd.get()-start),"acknowledged_per_second" to acknowledged.get()/seconds,
                        "ack_latency_p50_ms" to pct(.5),"ack_latency_p95_ms" to pct(.95),"ack_latency_p99_ms" to pct(.99),
                        "async_batches" to batches.sumOf { it.count },"async_mean_records" to if(batches.isEmpty())0.0 else batches.sumOf { it.sum }/batches.sumOf { it.count },
                        "async_min_records" to batches.minOfOrNull { it.min },"async_max_records" to batches.maxOfOrNull { it.max },
                        "async_mean_bytes" to if(batchBytes.isEmpty())0.0 else batchBytes.sumOf { it.sum }/batchBytes.sumOf { it.count },
                        "producer_transactions" to producerSql.commits.get(),"producer_statements" to producerSql.statements.get(),
                        "consumer_transactions" to consumerSql.commits.get(),"consumer_statements" to consumerSql.statements.get(),
                        "maintenance_work" to metrics.firstOrNull { it.name=="jpgmq.maintenance.work" }?.longSumData?.points?.associate {
                            (it.attributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("messaging.operation.name")) ?: "unknown") to it.value
                        },"maintenance_statements" to maintenanceSql.statements.get(),"maintenance_passes" to retiredMaintenancePasses+maintainers.sumOf { it.completedTasks },
                        "batch_shapes" to producerSql.shapes.toMap(),"maximum_backlog" to maximumBacklog,"final_positions" to finalPositions,
                        "peak_borrowed_connections" to measured.peak.get(),"peak_sampled_connections" to peakConnections,"peak_pool_waiters" to peakWaiting,"pool_timeouts" to timeouts.get(),
                        "acquisition" to acquisition.summary(),"connection_usage" to usage.summary(),"allocated_bytes" to maxOf(0,allocated()-allocated),
                        "gc_ms" to gcMillis()-gc,"peak_sampled_heap" to peakHeap,"before" to before,"after" to storage(pool),
                        "wal_bytes" to scalar(pool,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$walStart'::pg_lsn)::bigint").toLong(),
                        "consumer_restarted" to restarted.get(),"maintenance_restarted" to maintainerRestarted)
                    Files.writeString(directory.resolve("${case.name}-timeline.json"),json(samples)+"\n")
                    result
                } finally { withContext(NonCancellable) {
                    jobs.forEach(Job::cancel); jobs.joinAll()
                    consumers.forEach { runCatching { it.close() } }; maintainers.forEach(Maintenance::close)
                    sdk.close(); GlobalOpenTelemetry.resetForTest()
                    check(pool.hikariPoolMXBean.activeConnections==0) { "Leaked pool leases" }
                } }
            }
        }
    }

    private fun partition(case: Case,id: Int,perWriter: Int): Int = if(case.compacted)(id%perWriter%512)%partitions
        else (id%perWriter)%(partitions/writers)+(id/perWriter)*(partitions/writers)
    private fun isTombstone(case: Case,id: Int,perWriter: Int)=case.compacted && (id%perWriter/512)%4==1 && id%perWriter%4==0

    internal fun positions(source: DataSource,topic: Topic): List<List<Long>> = source.connection.use { connection ->
        connection.createStatement().use { it.executeQuery("""
            SELECT p.partition_id,p.next_offset,coalesce(a.next_offset,0),coalesce(f.next_offset,0)
            FROM jpgmq.partition_offsets p JOIN jpgmq.consumer_groups g ON g.topic_id=p.topic_id AND g.name='acceptance'
            JOIN jpgmq.group_assignments a ON a.group_id=g.id AND a.partition_id=p.partition_id
            LEFT JOIN jpgmq.compaction_frontiers f ON f.topic_id=p.topic_id AND f.partition_id=p.partition_id WHERE p.topic_id=${topic.id} ORDER BY p.partition_id
        """.trimIndent()).use { rows -> buildList { while(rows.next())add((1..4).map(rows::getLong)) } } }
    }
    internal fun storage(source: DataSource): Map<String,Any?> = source.connection.use { connection ->
        val result=linkedMapOf<String,Any?>()
        fun values(sql: String,vararg names: String) { connection.createStatement().use { it.executeQuery(sql).use { rows ->
            check(rows.next());names.forEachIndexed { index,name -> result[name]=rows.getLong(index+1) }
        } } }
        values("SELECT coalesce(sum(pg_total_relation_size(c.oid)),0),coalesce(sum(pg_relation_size(c.oid)),0),coalesce(sum(pg_indexes_size(c.oid)),0) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='jpgmq' AND c.relkind='r'","total_bytes","heap_bytes","index_bytes")
        result["toast_aux_bytes"]=(result["total_bytes"] as Long)-(result["heap_bytes"] as Long)-(result["index_bytes"] as Long)
        values("SELECT coalesce(sum(n_live_tup),0),coalesce(sum(n_dead_tup),0),coalesce(sum(autovacuum_count),0),coalesce(sum(autoanalyze_count),0) FROM pg_stat_user_tables WHERE schemaname='jpgmq'","live_tuples","dead_tuples","autovacuum","autoanalyze")
        values("SELECT count(*) FILTER(WHERE state='active'),count(*) FILTER(WHERE state='sealed'),count(*) FILTER(WHERE state='reclaimed'),count(*) FILTER(WHERE state='reclaiming') FROM jpgmq.storage_windows","active_windows","sealed_windows","reclaimed_windows","reclaiming_windows")
        values("SELECT count(*) FROM jpgmq.window_partition_ends","boundary_rows")
        values("SELECT coalesce(sum(pg_relation_size(c.oid)),0),coalesce(sum(pg_indexes_size(c.oid)),0),coalesce(sum(pg_total_relation_size(c.oid)),0) FROM pg_class c JOIN pg_namespace n ON n.oid=c.relnamespace WHERE n.nspname='jpgmq' AND c.relkind='r' AND c.relname LIKE 'compacted_%'","base_heap_bytes","base_index_bytes","base_total_bytes")
        values("SELECT coalesce(sum(n_dead_tup),0),coalesce(sum(autovacuum_count),0),coalesce(sum(n_tup_del),0),coalesce(sum(n_tup_ins),0) FROM pg_stat_user_tables WHERE schemaname='jpgmq' AND relname LIKE 'compacted_%'","base_dead_tuples","base_autovacuum","base_deletes","base_inserts")
        values("SELECT coalesce(sum(greatest(e.next_offset-f.next_offset,0)),0) FROM (SELECT topic_id,partition_id,max(next_offset) AS next_offset FROM jpgmq.window_partition_ends JOIN jpgmq.storage_windows USING(topic_id,window_id) WHERE state='sealed' GROUP BY topic_id,partition_id) e JOIN jpgmq.compaction_frontiers f USING(topic_id,partition_id)","sealed_unfolded_offsets")
        values("SELECT count(*) FILTER(WHERE wait_event_type='Lock'),coalesce(max(extract(epoch FROM(clock_timestamp()-xact_start))*1000),0)::bigint FROM pg_stat_activity WHERE datname=current_database() AND usename=current_user","lock_waiters","max_transaction_ms")
        values("SELECT coalesce(max(job_id),0) FROM jpgmq.compaction_state","compaction_job")
        values("SELECT count(*) FROM jpgmq.group_members","members")
        result
    }
    private fun verifyState(source: DataSource,topic: Topic,case: Case,perWriter: Int,published: LongArray) {
        val expected=HashMap<Int,Pair<Long,Long?>>()
        published.forEachIndexed { id,offset -> if(offset>=0) {
            val key=id%perWriter%512
            if(offset>(expected[key]?.first ?: -1))expected[key]=offset to if(isTombstone(case,id,perWriter))null else id.toLong()
        } }
        val actual=HashMap<Int,Pair<Long,Long?>>()
        Consumer.bootstrap(source,topic,GroupConfig("verification",InitialOffset.EARLIEST)).use { consumer ->
            do {
                val batch=consumer.poll(batchSize,wait=Duration.ZERO)
                batch.records.forEach { record -> actual[ByteBuffer.wrap(record.key!!).long.toInt()]=record.offset to record.value?.let { ByteBuffer.wrap(it).long } }
                consumer.commit(batch)
                val state=consumer.bootstrapProgress()
            } while(state.size!=partitions || state.values.any { !it.complete })
        }
        check(expected.filterValues { it.second!=null }==actual.filterValues { it.second!=null }) { "Compacted rebuild differs from acknowledged publishing state" }
        check(case.compacted)
    }
    internal class Timings(private val capacity: Int) {
        private val values=LongArray(capacity); private var count=0;private var sum=0L;private var max=0L
        @Synchronized fun add(nanos: Long) { if(count<capacity)values[count]=nanos;count++;sum+=nanos;max=maxOf(max,nanos) }
        @Synchronized fun clear() { count=0;sum=0;max=0 }
        @Synchronized fun summary(): Map<String,Any> {
            val data=values.take(minOf(count,capacity)).sorted()
            return mapOf("count" to count,"total_seconds" to sum/1e9,"mean_ms" to if(count==0)0.0 else sum/count/1e6,
                "p95_ms" to if(data.isEmpty())0.0 else data[((data.size-1)*.95).toInt()]/1e6,"max_ms" to max/1e6)
        }
    }
    internal class MeasuredSource(private val delegate: DataSource,private val timing: Timings): DataSource by delegate {
        val active=AtomicInteger();val peak=AtomicInteger()
        override fun getConnection(): Connection {
            val start=System.nanoTime();val raw=delegate.connection
            timing.add(System.nanoTime()-start);peak.accumulateAndGet(active.incrementAndGet(),::maxOf)
            return object : Connection by raw {
                private val returned=AtomicBoolean()
                override fun close() { try { raw.close() } finally { if(returned.compareAndSet(false,true))active.decrementAndGet() } }
            }
        }
    }
    internal class CountedSource(private val delegate: DataSource): DataSource by delegate {
        val statements=AtomicLong();val commits=AtomicLong();val committedRecords=AtomicLong()
        val shapes=java.util.concurrent.ConcurrentHashMap<Int,Long>()
        @Volatile var compactionInputSql: String?=null
        private val timers=java.util.concurrent.ConcurrentHashMap<String,Timings>()
        fun clearTimings() { timers.values.forEach(Timings::clear) }
        fun timingSummary()=timers.toSortedMap().mapValues { it.value.summary() }
        private fun <T> timed(name: String,action: ()->T): T {
            val timer=timers.computeIfAbsent(name) { Timings(20000) }
            val began=System.nanoTime()
            try { return action() } finally { timer.add(System.nanoTime()-began) }
        }
        override fun getConnection(): Connection {
            val raw=delegate.connection
            val borrowed=System.nanoTime()
            return object : Connection by raw {
                private var records=0
                override fun prepareStatement(sql: String): PreparedStatement {
                    statements.incrementAndGet()
                    if(sql.startsWith("INSERT INTO jpgmq.topic_"))records+=sql.count { it=='?' }/6
                    val statement=timed("prepare") { raw.prepareStatement(sql) }
                    val text=sql.trimStart()
                    val category=when {
                        text.startsWith("WITH prefix AS MATERIALIZED") -> "candidate_prepare"
                        text.startsWith("DELETE FROM jpgmq.compacted_") -> "base_delete"
                        text.startsWith("INSERT INTO jpgmq.compacted_") -> "base_insert"
                        text.startsWith("MERGE INTO jpgmq.compacted_") -> "base_merge"
                        text.startsWith("INSERT INTO jpgmq.compaction_candidates") -> "candidate_insert"
                        text.startsWith("DELETE FROM jpgmq.compaction_candidates") -> "candidate_clear"
                        sql.contains("FROM jpgmq.compaction_state s JOIN") -> "controller_lock"
                        text.startsWith("SELECT window_id,partition_id,start_offset,end_offset FROM") -> "range_selection"
                        text.startsWith("UPDATE jpgmq.compaction_state SET status='ready'") -> "ready"
                        text.startsWith("UPDATE jpgmq.compaction_state SET status='published'") -> "publication"
                        text.startsWith("UPDATE jpgmq.compaction_frontiers") -> "frontier"
                        text.startsWith("INSERT INTO jpgmq.topic_") -> "insert"
                        sql.contains("ORDER BY topic_id, partition_id FOR NO KEY UPDATE") -> "head_lock"
                        text.startsWith("UPDATE jpgmq.partition_offsets") -> "head_update"
                        sql.contains("SELECT active_window FROM") -> "window_lock"
                        sql.contains("SELECT r.record_offset") || text.startsWith("WITH frontier") -> "read"
                        sql.contains("bound_group_transaction") -> "ownership_timeout"
                        sql.contains("FROM jpgmq.replay_floors") -> "replay_validity"
                        sql.contains("UPDATE jpgmq.group_assignments") -> "progress_update"
                        sql.contains("FOR SHARE OF g") || sql.contains("FROM jpgmq.consumer_groups") -> "ownership"
                        sql.contains("jpgmq.group_assignments") -> "assignments_progress"
                        else -> "other"
                    }
                    if(category=="candidate_prepare")compactionInputSql=sql
                    return object : PreparedStatement by statement {
                        override fun executeQuery()=timed(category) { statement.executeQuery() }
                        override fun executeUpdate()=timed(category) { statement.executeUpdate() }
                        override fun executeBatch()=timed(category) { statement.executeBatch() }
                        override fun execute()=timed(category) { statement.execute() }
                    }
                }
                override fun createStatement(): java.sql.Statement { statements.incrementAndGet();return raw.createStatement() }
                override fun commit() {
                    timed("commit") { raw.commit() };commits.incrementAndGet()
                    if(records>0) { shapes.merge(records,1,Long::plus);committedRecords.addAndGet(records.toLong()) }
                    records=0
                }
                override fun close() { try { raw.close() } finally { timers.computeIfAbsent("connection_loan") { Timings(20000) }.add(System.nanoTime()-borrowed) } }
            }
        }
    }
    internal fun scalar(source: DataSource,sql: String): String = source.connection.use { connection -> connection.createStatement().use {
        it.executeQuery(sql).use { rows -> check(rows.next());rows.getString(1) }
    } }
    internal fun gcMillis()=ManagementFactory.getGarbageCollectorMXBeans().sumOf { maxOf(0,it.collectionTime) }
    internal fun allocated(): Long {
        val bean=ManagementFactory.getThreadMXBean() as com.sun.management.ThreadMXBean
        return if(bean.isThreadAllocatedMemoryEnabled)bean.getThreadAllocatedBytes(bean.allThreadIds).sumOf { maxOf(0,it) } else 0
    }
    internal fun json(value: Any?): String = when(value) {
        null -> "null"
        is String -> "\""+value.replace("\\","\\\\").replace("\"","\\\"").replace("\n","\\n")+"\""
        is Number,is Boolean -> value.toString()
        is Map<*,*> -> value.entries.joinToString(",",prefix="{",postfix="}") { json(it.key.toString())+":"+json(it.value) }
        is Iterable<*> -> value.joinToString(",",prefix="[",postfix="]") { json(it) }
        else -> error("Unsupported JSON value $value")
    }
}
