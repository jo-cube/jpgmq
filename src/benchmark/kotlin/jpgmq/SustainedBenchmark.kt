package jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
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
import java.time.Duration
import java.util.concurrent.Semaphore
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLongArray
import java.util.concurrent.locks.LockSupport

// Uses the acceptance fixtures, pool/SQL measurements and integrity checks. Fixed profiles only.
internal object SustainedBenchmark {
    private val b=AcceptanceBenchmark
    private data class Case(val name: String,val bytes: Int=256,val async: Boolean=false,
        val batch: Int=256,val poll: Int=256,val byteBudget: Long=1024*1024,val lingerMillis: Long=10,
        val coalesceMillis: Long=0,val workers: Int=2,val warmup: Int=2,val seconds: Int=8,
        val maxRecords: Int=1200000,val maintenance: Boolean=false,val rate: Int=0,val keys: Int=1024,val budgetMiB: Int=2048,val relationBudgetMiB: Int=budgetMiB,val baseDiagnostics: Boolean=false)
    private val directory=Path.of("build/sustained")
    private const val partitions=8

    suspend fun run(args: List<String>) {
        val cases=if(args.firstOrNull()=="capacity") {
            require(args.size in 2..4) { "Use steady capacity <20000..80000 records/s> [15..90 seconds] [1024..65536 keys]." }
            val rate=args[1].toInt();val seconds=args.getOrNull(2)?.toInt()?:30;val keys=args.getOrNull(3)?.toInt()?:1024
            require(keys in 1024..65536 && keys%partitions==0)
            require(rate in 20000..80000 && seconds in 15..90 && rate.toLong()*(seconds+15)<=5000000)
            listOf(Case("capacity-$rate-$seconds-k$keys",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,
                lingerMillis=250,warmup=15,seconds=seconds,maxRecords=rate*(seconds+15)+8192,maintenance=true,rate=rate,keys=keys,budgetMiB=4096))
        } else when(args.singleOrNull()?:"calibrate") {
            "amplification" -> listOf(Case("amplification-default",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,
                lingerMillis=250,warmup=15,seconds=180,maxRecords=4000000,maintenance=true,rate=20000,keys=16384,
                budgetMiB=4096,relationBudgetMiB=1024,baseDiagnostics=true))
            "calibrate" -> listOf(Case("cal-default",warmup=1,seconds=3,maxRecords=500000),
                Case("cal-batched",batch=1024,poll=8192,byteBudget=8L*1024*1024,warmup=1,seconds=3,maxRecords=1000000))
            "batched" -> listOf(Case("cal-batched",batch=1024,poll=8192,byteBudget=8L*1024*1024,warmup=1,seconds=3,maxRecords=1000000))
            "foreground" -> listOf(
                Case("async-256",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,lingerMillis=250,warmup=1,seconds=5,maxRecords=1800000),
                Case("async-1024",bytes=1024,async=true,batch=1024,poll=8192,byteBudget=16L*1024*1024,lingerMillis=250,warmup=1,seconds=4,maxRecords=700000),
                Case("async-8192",bytes=8192,async=true,batch=1024,poll=8192,byteBudget=16L*1024*1024,lingerMillis=250,warmup=1,seconds=4,maxRecords=110000))
            "poll-only" -> listOf(Case("poll-only",poll=8192,byteBudget=8L*1024*1024,warmup=1,seconds=6,maxRecords=1500000))
            "large-batch" -> listOf(Case("large-batch",async=true,batch=4096,poll=8192,byteBudget=16L*1024*1024,
                lingerMillis=1000,warmup=1,seconds=3,maxRecords=1800000))
            "latency" -> listOf(Case("coalesce-1s",async=true,batch=4096,poll=10000,byteBudget=16L*1024*1024,
                lingerMillis=1000,coalesceMillis=1000,maxRecords=500000))
            "workers" -> listOf(Case("four-workers",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,lingerMillis=250,workers=4,warmup=1,seconds=3,maxRecords=2200000))
            "durable-payloads" -> listOf(
                Case("disk-async-1024",bytes=1024,async=true,batch=1024,poll=8192,byteBudget=16L*1024*1024,lingerMillis=250,seconds=10,maxRecords=1700000,budgetMiB=2560),
                Case("disk-async-8192",bytes=8192,async=true,batch=1024,poll=8192,byteBudget=16L*1024*1024,lingerMillis=250,seconds=10,maxRecords=250000,budgetMiB=2560))
            "disk-maintenance" -> listOf(Case("disk-maintenance",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,
                lingerMillis=250,warmup=15,seconds=45,maxRecords=1500000,maintenance=true,rate=20000))
            "durable" -> listOf(Case("disk-default",seconds=8,maxRecords=2000000),
                Case("disk-batched",batch=1024,poll=8192,byteBudget=8L*1024*1024,seconds=20,maxRecords=6500000,budgetMiB=3584))
            "stable-maintenance" -> listOf(Case("stable-maintenance",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,
                lingerMillis=250,warmup=15,seconds=90,maxRecords=2400000,maintenance=true,rate=20000))
            "maintenance" -> listOf(Case("maintenance",async=true,batch=1024,poll=8192,byteBudget=8L*1024*1024,
                lingerMillis=250,warmup=5,seconds=20,maxRecords=1500000,maintenance=true,rate=30000))
            else -> error("Use steady calibrate, batched, foreground, poll-only, large-batch, latency, workers, durable, durable-payloads, disk-maintenance, maintenance, or stable-maintenance.")
        }
        Files.createDirectories(directory)
        for(case in cases) {
            val result=measure(case)
            Files.writeString(directory.resolve("${case.name}.json"),b.json(result)+"\n")
            println("STEADY "+b.json(result))
        }
    }

    private suspend fun measure(case: Case): Map<String,Any?> = coroutineScope {
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource=database.source.apply { tcpKeepAlive=true }
                maximumPoolSize=12;minimumIdle=12;connectionTimeout=2000;validationTimeout=1000
                maxLifetime=0;keepaliveTime=0;poolName="steady-${case.name}"
            }).use { pool ->
                Jpgmq.initialize(pool)
                val durability=b.scalar(pool,"SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')")
                check(durability=="on:on:on") { "Durability must remain enabled: $durability" }
                val databaseVersion=b.scalar(pool,"SHOW server_version")
                List(12) { pool.connection }.forEach(java.sql.Connection::close)
                val topic=pool.connection.use { c -> c.autoCommit=false
                    Jpgmq.createTopic(c,TopicConfig("steady",partitions,case.maintenance,
                        if(case.maintenance)Duration.ofSeconds(2) else null)).also { c.commit() }
                }
                val reader=InMemoryMetricReader.create()
                val sdk=OpenTelemetrySdk.builder().setMeterProvider(SdkMeterProvider.builder().registerMetricReader(reader).build())
                    .setTracerProvider(SdkTracerProvider.builder().setSampler(Sampler.alwaysOff()).build()).build()
                GlobalOpenTelemetry.resetForTest();GlobalOpenTelemetry.set(sdk)
                val acquisition=AcceptanceBenchmark.Timings(100000)
                val measured=AcceptanceBenchmark.MeasuredSource(pool,acquisition)
                val producer=AcceptanceBenchmark.CountedSource(measured)
                val consumerSource=AcceptanceBenchmark.CountedSource(measured)
                val storageSource=AcceptanceBenchmark.CountedSource(measured)
                val consumers=List(case.workers) { Consumer(consumerSource,topic,GroupConfig("acceptance",InitialOffset.EARLIEST)) }
                consumers.forEach { check(it.poll(wait=Duration.ZERO).records.isEmpty()) }
                val maintainers=if(case.maintenance)List(2) { Jpgmq.start(storageSource) } else emptyList()
                val jobs=ArrayList<Job>()
                try {
                    val maxPerWriter=case.maxRecords/case.workers
                    val capacity=maxPerWriter*case.workers
                    val offered=AtomicInteger();val received=AtomicInteger();val acknowledged=AtomicInteger()
                    val admission=AcceptanceBenchmark.Timings(50000)
                    val generation=AcceptanceBenchmark.Timings(50000)
                    val publication=AcceptanceBenchmark.Timings(50000)
                    val pollTimes=AcceptanceBenchmark.Timings(50000)
                    val validation=AcceptanceBenchmark.Timings(50000)
                    val commitTimes=AcceptanceBenchmark.Timings(50000)
                    val creditWait=AcceptanceBenchmark.Timings(50000)
                    val pollShapes=java.util.concurrent.ConcurrentHashMap<Int,Long>()
                    val submitted=AtomicLongArray(capacity)
                    val pubOffsets=LongArray(capacity) { -1 }
                    val ackOffsets=LongArray(capacity) { -1 }
                    val ackAt=LongArray(capacity)
                    val progress=AtomicLongArray(partitions)
                    val window=minOf(65536,maxOf(case.batch*case.workers,(64*1024*1024/case.bytes)))
                    val credits=Semaphore(window,true)
                    val stop=AtomicBoolean();val leave=AtomicBoolean();val capped=AtomicBoolean()
                    val gate=CompletableDeferred<Unit>()
                    val template=ByteArray(case.bytes).also(java.util.Random(42)::nextBytes)
                    val budgetWal=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                    val start=System.nanoTime()
                    val writers=(0 until case.workers).map { writer -> async(Dispatchers.IO) {
                        gate.await()
                        val sync=Publisher(producer,topic)
                        val async=if(case.async)AsyncPublisher(producer,topic,AsyncPublisherConfig(maxBatchRecords=case.batch,
                            maxBatchBytes=case.byteBudget,linger=Duration.ofMillis(case.lingerMillis),
                            maxBufferedRecords=maxOf(4096,case.batch),maxBufferedBytes=maxOf(8L*1024*1024,case.byteBudget))) else null
                        val receipts=ArrayDeque<Pair<Int,PendingPublication>>()
                        var sequence=0
                        val last=LongArray(partitions) { -1 }
                        fun complete(id: Int,result: PublishedRecord) {
                            check(result.partition==partition(case,id,maxPerWriter))
                            check(result.offset>last[result.partition]);last[result.partition]=result.offset
                            pubOffsets[id]=result.offset
                        }
                        suspend fun receipt() { val (id,pending)=receipts.removeFirst();complete(id,pending.await()) }
                        try {
                            while(!stop.get()) {
                                currentCoroutineContext().ensureActive()
                                val count=minOf(case.batch,maxPerWriter-sequence)
                                if(count==0) { capped.set(true);break }
                                val waiting=System.nanoTime()
                                while(!credits.tryAcquire(count,100,TimeUnit.MILLISECONDS)) {
                                    currentCoroutineContext().ensureActive()
                                    if(stop.get())break
                                }
                                if(stop.get())break
                                creditWait.add(System.nanoTime()-waiting)
                                if(case.rate>0) {
                                    val target=start+sequence.toLong()*case.workers*1_000_000_000/case.rate
                                    while(System.nanoTime()<target) { currentCoroutineContext().ensureActive();LockSupport.parkNanos(minOf(10_000_000,target-System.nanoTime())) }
                                }
                                val making=System.nanoTime()
                                val input=ArrayList<PublishRecord>(count)
                                val ids=IntArray(count)
                                repeat(count) { index ->
                                    val id=writer*maxPerWriter+sequence
                                    val key=if(case.maintenance)sequence%case.keys else id
                                    val tombstone=case.maintenance && sequence/case.keys%4==1 && key%4==0
                                    submitted[id]=System.nanoTime()
                                    val value=if(tombstone)null else template.copyOf().also { ByteBuffer.wrap(it).putLong(id.toLong()) }
                                    input.add(PublishRecord(value,ByteBuffer.allocate(8).putLong(key.toLong()).array(),
                                        listOf(Header("id",ByteBuffer.allocate(8).putLong(id.toLong()).array())),partition(case,id,maxPerWriter)))
                                    ids[index]=id;sequence++
                                }
                                generation.add(System.nanoTime()-making);offered.addAndGet(count)
                                if(async==null) {
                                    val before=System.nanoTime()
                                    sync.publish(input).forEachIndexed { i,result -> complete(ids[i],result) }
                                    publication.add(System.nanoTime()-before)
                                } else {
                                    input.forEachIndexed { index,record ->
                                        val before=System.nanoTime();receipts.addLast(ids[index] to async.submit(record));admission.add(System.nanoTime()-before)
                                        while(receipts.isNotEmpty() && (receipts.first().second.isCompleted || receipts.size>=4096))receipt()
                                    }
                                }
                            }
                            async?.shutdown();while(receipts.isNotEmpty())receipt()
                        } finally { async?.close() }
                    } }.also(jobs::addAll)
                    val consuming=consumers.map { consumer -> async(Dispatchers.IO) {
                        gate.await()
                        val last=LongArray(partitions) { -1 }
                        while(!leave.get()) {
                            currentCoroutineContext().ensureActive()
                            if(case.coalesceMillis>0)delay(case.coalesceMillis)
                            var began=System.nanoTime()
                            val batch=consumer.poll(case.poll,case.byteBudget,Duration.ofMillis(100))
                            pollTimes.add(System.nanoTime()-began)
                            received.addAndGet(batch.records.size)
                            began=System.nanoTime()
                            batch.records.forEach { record ->
                                val id=ByteBuffer.wrap(record.headers.first { it.name=="id" }.value).long.toInt()
                                check(id in 0 until capacity && submitted[id]>0)
                                check(record.partition==partition(case,id,maxPerWriter) && record.offset>last[record.partition])
                                last[record.partition]=record.offset
                                check(ByteBuffer.wrap(record.key!!).long==(if(case.maintenance)id%maxPerWriter%case.keys else id).toLong())
                                val sequence=id%maxPerWriter
                                val expectedTombstone=case.maintenance && sequence/case.keys%4==1 && sequence%case.keys%4==0
                                check((record.value==null)==expectedTombstone)
                                record.value?.let { value ->
                                    check(value.size==case.bytes && ByteBuffer.wrap(value).long==id.toLong())
                                    check(value.last()==template.last())
                                    if(id%64==0)for(i in 8 until value.size)check(value[i]==template[i])
                                }
                            }
                            validation.add(System.nanoTime()-began)
                            began=System.nanoTime();consumer.commit(batch);commitTimes.add(System.nanoTime()-began)
                            if(batch.records.isNotEmpty()) {
                                pollShapes.merge(batch.records.size,1,Long::plus)
                                val now=System.nanoTime()
                                batch.records.forEach { record ->
                                    val id=ByteBuffer.wrap(record.headers.first { it.name=="id" }.value).long.toInt()
                                    check(ackOffsets[id]==-1L);ackOffsets[id]=record.offset;ackAt[id]=now
                                }
                                acknowledged.addAndGet(batch.records.size)
                                var released=0
                                batch.nextOffsets.forEach { (partition,end) ->
                                    val previous=progress.getAndSet(partition,end);check(end>=previous);released+=Math.toIntExact(end-previous)
                                }
                                credits.release(released)
                            }
                        }
                    } }.also(jobs::addAll)
                    val publisherCompletion=async { writers.awaitAll() }.also(jobs::add)
                    val samples=ArrayList<Map<String,Any?>>()
                    val diagnostics=ArrayList<Map<String,Any?>>()
                    var previousBaseOffsets: Map<Int,Long>?=null
                    var previousBaseBlocks=0L
                    var diagnosticNanos=0L
                    val monitoring=launch(Dispatchers.IO) {
                        gate.await()
                        while(!leave.get()) {
                            val positions=b.positions(pool,topic)
                            val storage=b.storage(pool)
                            if(case.baseDiagnostics && samples.size%10==0) {
                                val began=System.nanoTime()
                                val snapshot=StorageAmplificationBenchmark.base(pool,topic,previousBaseBlocks,previousBaseOffsets)
                                @Suppress("UNCHECKED_CAST")
                                val offsets=snapshot["partition_offsets"] as Map<Int,Long>
                                previousBaseOffsets=offsets;previousBaseBlocks=(snapshot["heap_bytes"] as Long)/8192
                                diagnosticNanos+=System.nanoTime()-began
                                diagnostics.add(snapshot+mapOf("seconds" to (System.nanoTime()-start)/1e9))
                            }
                            val walBytes=b.scalar(pool,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$budgetWal'::pg_lsn)::bigint").toLong()
                            check(walBytes<case.budgetMiB.toLong()*1024*1024 && (storage["total_bytes"] as Long)<case.relationBudgetMiB.toLong()*1024*1024) { "Write/storage budget exceeded" }
                            samples.add(mapOf("seconds" to (System.nanoTime()-start)/1e9,"published" to producer.committedRecords.get(),
                                "received" to received.get(),"acknowledged" to acknowledged.get(),"progressed" to (0 until partitions).sumOf(progress::get),
                                "positions" to positions,"backlog" to positions.sumOf { it[1]-it[2] },"active" to pool.hikariPoolMXBean.activeConnections,
                                "waiters" to pool.hikariPoolMXBean.threadsAwaitingConnection,"heap" to ManagementFactory.getMemoryMXBean().heapMemoryUsage.used,
                                "threads" to ManagementFactory.getThreadMXBean().threadCount,"maintenance_metrics" to metrics(reader),"storage" to storage,"wal_bytes" to walBytes,"passes" to maintainers.sumOf { it.completedTasks }))
                            delay(1000)
                        }
                    }.also(jobs::add)
                    fun counts()=listOf(offered.get().toLong(),producer.committedRecords.get(),received.get().toLong(),acknowledged.get().toLong(),(0 until partitions).sumOf(progress::get))
                    fun clearTimers() {
                        listOf(producer,consumerSource,storageSource).forEach { it.clearTimings() }
                        listOf(acquisition,admission,generation,publication,pollTimes,validation,commitTimes,creditWait).forEach { it.clear() }
                    }
                    gate.complete(Unit)
                    delay(case.warmup*1000L)
                    val initialPositions=b.positions(pool,topic);val wal=b.scalar(pool,"SELECT pg_current_wal_insert_lsn()::text")
                    clearTimers();measured.peak.set(0)
                    val cpu=cpuNanos();val allocated=b.allocated();val gc=b.gcMillis()
                    val firstShapes=producer.shapes.toMap();val firstPollShapes=pollShapes.toMap();val firstMetrics=metrics(reader)
                    val first=System.nanoTime();val firstCounts=counts();val firstStorage=b.storage(pool)
                    delay(case.seconds*1000L)
                    val finalCounts=counts();val end=System.nanoTime();stop.set(true)
                    val elapsed=(end-first)/1e9
                    val phaseShapes=producer.shapes.mapValues { (size,count) -> count-firstShapes.getOrDefault(size,0) }.filterValues { it>0 }
                    val phasePollShapes=pollShapes.mapValues { (size,count) -> count-firstPollShapes.getOrDefault(size,0) }.filterValues { it>0 }
                    val phaseMetrics=metrics(reader).mapValues { (key,value) -> value-firstMetrics.getOrDefault(key,0.0) }
                    val phase=mapOf("producer" to producer.timingSummary(),"consumer" to consumerSource.timingSummary(),"maintenance" to storageSource.timingSummary(),
                        "acquisition" to acquisition.summary(),"async_admission" to admission.summary(),"harness_generation" to generation.summary(),
                        "sync_publish" to publication.summary(),"poll" to pollTimes.summary(),"harness_validation" to validation.summary(),
                        "consumer_commit" to commitTimes.summary(),"credit_wait" to creditWait.summary())
                    val allocatedDelta=b.allocated()-allocated;val gcDelta=b.gcMillis()-gc;val cpuDelta=cpuNanos()-cpu
                    val finalPositions=b.positions(pool,topic)
                    val finalStorage=b.storage(pool)
                    val phaseWal=b.scalar(pool,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)::bigint").toLong()
                    check(!capped.get()) { "Record budget exhausted before the fixed measurement interval ended; do not report this as sustained capacity." }
                    check(phaseWal<case.budgetMiB.toLong()*1024*1024 && (finalStorage["total_bytes"] as Long)<case.relationBudgetMiB.toLong()*1024*1024) { "Write budget exceeded" }
                    withTimeout(30000) { publisherCompletion.await()
                        while((0 until partitions).sumOf(progress::get)<offered.get())delay(10)
                    }
                    val drained=System.nanoTime();leave.set(true);consuming.awaitAll();monitoring.join()
                    check(producer.committedRecords.get()==offered.get().toLong())
                    repeat(capacity) { id ->
                        if(ackOffsets[id]>=0)check(ackOffsets[id]==pubOffsets[id])
                        if(!case.maintenance && pubOffsets[id]>=0)check(ackOffsets[id]==pubOffsets[id])
                    }
                    consumers.forEach(Consumer::close)
                    if(case.maintenance)delay(2000)
                    val allPositions=b.positions(pool,topic);check(allPositions.all { it[1]==it[2] })
                    if(case.maintenance)verifyKeyedState(pool,topic,pubOffsets,maxPerWriter,case.keys)
                    val candidatePlan: List<String>?=if(case.maintenance) {
                        maintainers.forEach(Maintenance::close)
                        storageSource.compactionInputSql?.let { sql ->
                            val active=b.scalar(pool,"SELECT active_window FROM jpgmq.topics WHERE id=${topic.id}")
                            val diagnostic=sql.replace(Regex("topic_[0-9]+_w[0-9]+"),"topic_${topic.id}_w$active")
                            pool.connection.use { connection ->
                                connection.prepareStatement("EXPLAIN (ANALYZE,BUFFERS,TIMING OFF) $diagnostic").use { statement ->
                                    statement.setInt(1,0);statement.setLong(2,0);statement.setLong(3,Long.MAX_VALUE)
                                    statement.setInt(4,0);statement.setLong(5,Long.MAX_VALUE)
                                    statement.executeQuery().use { rows -> buildList<String> { while(rows.next())add(rows.getString(1)) } }
                                }
                            }
                        }
                    } else null
                    val latency=LongArray(ackAt.count { it in first..end })
                    var latencyIndex=0
                    ackAt.indices.forEach { if(ackAt[it] in first..end)latency[latencyIndex++]=ackAt[it]-submitted[it] }
                    latency.sort()
                    fun percentile(fraction: Double)=if(latency.isEmpty())0.0 else latency[((latency.size-1)*fraction).toInt()]/1e6
                    val delta=finalCounts.zip(firstCounts) { a,z -> a-z }
                    val result=linkedMapOf<String,Any?>("case" to case.name,"jdk" to System.getProperty("java.version"),"postgresql" to databaseVersion,"durability" to durability,"value_bytes" to case.bytes,"async" to case.async,
                        "workers" to case.workers,"keyspace" to case.keys,"partitions" to partitions,"producer_batch" to case.batch,"poll_records" to case.poll,
                        "byte_budget" to case.byteBudget,"linger_ms" to case.lingerMillis,"coalesce_ms" to case.coalesceMillis,
                        "credit_records" to window,"configured_rate" to case.rate,"warmup_seconds" to case.warmup,"measurement_seconds" to elapsed,
                        "window_counts" to delta,"window_offered_per_s" to delta[0]/elapsed,"window_published_per_s" to delta[1]/elapsed,
                        "window_received_per_s" to delta[2]/elapsed,"window_acknowledged_per_s" to delta[3]/elapsed,"window_progress_per_s" to delta[4]/elapsed,
                        "start_positions" to initialPositions,"end_positions" to finalPositions,"final_positions" to allPositions,
                        "drain_seconds" to (drained-end)/1e9,"final_offered" to offered.get(),"final_acknowledged" to acknowledged.get(),
                        "ack_p50_ms" to percentile(.5),"ack_p95_ms" to percentile(.95),"ack_p99_ms" to percentile(.99),
                        "phase_timing" to phase,"jvm_cpu_seconds" to cpuDelta/1e9,"allocated_bytes" to allocatedDelta,"gc_ms" to gcDelta,
                        "peak_borrowed" to measured.peak.get(),"window_wal_bytes" to phaseWal,"start_storage" to firstStorage,"end_storage" to finalStorage,
                        "after_drain_storage" to b.storage(pool),"producer_batch_shapes" to producer.shapes.toMap(),"ack_batch_shapes" to pollShapes.toMap(),
                        "phase_producer_shapes" to phaseShapes,"phase_ack_shapes" to phasePollShapes,"phase_metrics" to phaseMetrics,
                        "base_diagnostics" to diagnostics,"base_diagnostic_seconds" to diagnosticNanos/1e9,"candidate_plan" to candidatePlan,"maintenance_passes" to maintainers.sumOf { it.completedTasks },"maintenance_failure" to maintainers.mapNotNull { it.lastFailure?.toString() })
                    Files.writeString(directory.resolve("${case.name}-timeline.json"),b.json(samples)+"\n")
                    result
                } finally { withContext(NonCancellable) {
                    jobs.forEach(Job::cancel);jobs.joinAll();consumers.forEach { runCatching { it.close() } };maintainers.forEach(Maintenance::close)
                    sdk.close();GlobalOpenTelemetry.resetForTest();check(pool.hikariPoolMXBean.activeConnections==0)
                } }
            }
        }
    }
    private fun verifyKeyedState(source: javax.sql.DataSource,topic: Topic,published: LongArray,perWriter: Int,keys: Int) {
        val expected=HashMap<Int,Pair<Long,Long?>>()
        published.forEachIndexed { id,offset -> if(offset>=0) {
            val sequence=id%perWriter;val key=sequence%keys
            if(offset>(expected[key]?.first ?: -1))expected[key]=offset to if(sequence/keys%4==1 && key%4==0)null else id.toLong()
        } }
        val actual=HashMap<Int,Pair<Long,Long?>>()
        Consumer.bootstrap(source,topic,GroupConfig("verification",InitialOffset.EARLIEST)).use { consumer ->
            do {
                val batch=consumer.poll(8192,16L*1024*1024,Duration.ZERO)
                batch.records.forEach { record -> actual[ByteBuffer.wrap(record.key!!).long.toInt()]=record.offset to record.value?.let { ByteBuffer.wrap(it).long } }
                consumer.commit(batch)
                val status=consumer.bootstrapProgress()
            } while(status.size!=partitions || status.values.any { !it.complete })
        }
        check(expected.filterValues { it.second!=null }==actual.filterValues { it.second!=null }) { "Keyed replay differs from successful publications" }
    }
    private fun metrics(reader: InMemoryMetricReader): Map<String,Double> = buildMap {
        for(metric in reader.collectAllMetrics()) {
            when(metric.name) {
                "jpgmq.producer.queue.duration" -> {
                    put("queue_seconds",metric.histogramData.points.sumOf { it.sum })
                    put("queue_batches",metric.histogramData.points.sumOf { it.count }.toDouble())
                }
                "jpgmq.producer.batch.records" -> {
                    put("buffered_records",metric.histogramData.points.sumOf { it.sum })
                    put("buffered_batches",metric.histogramData.points.sumOf { it.count }.toDouble())
                }
                "jpgmq.operation.duration" -> metric.histogramData.points.forEach {
                    val operation=it.attributes.get(io.opentelemetry.api.common.AttributeKey.stringKey("messaging.operation.name"))
                    if(operation in listOf("compact","reclaim","provision","rotate")) {
                        put("seconds:$operation",it.sum);put("calls:$operation",it.count.toDouble())
                    }
                }
                "jpgmq.maintenance.work" -> metric.longSumData.points.forEach {
                    put("work:"+it.attributes,it.value.toDouble())
                }
            }
        }
    }
    private fun partition(case: Case,id: Int,perWriter: Int)=if(case.maintenance)(id%perWriter%case.keys)%partitions
        else (id/perWriter)*(partitions/case.workers)+(id%perWriter)%(partitions/case.workers)
    private fun cpuNanos()=(ManagementFactory.getOperatingSystemMXBean() as com.sun.management.OperatingSystemMXBean).processCpuTime
}
