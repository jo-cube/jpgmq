package jpgmq

import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import org.postgresql.ds.PGSimpleDataSource
import java.lang.management.ManagementFactory
import java.nio.ByteBuffer
import java.nio.file.Files
import java.nio.file.Path
import java.sql.Connection
import java.time.Duration
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.sql.DataSource

object AsyncPublishingBenchmark {
    private data class Case(val batch: Int, val partitions: Int, val payload: Int, val writers: Int)
    private class Counters {
        val active=AtomicInteger(); val peak=AtomicInteger(); val commits=AtomicInteger()
    }

    @JvmStatic fun main(args: Array<String>) = runBlocking<Unit> {
        val records=args.getOrNull(0)?.toInt()?:1024
        require(records in 256..4096) { "Use 256..4096 records per writer to bound database writes." }
        val name="jpgmq_async_bench_${UUID.randomUUID().toString().replace("-", "")}"
        val admin=source("postgres","postgres")
        admin.connection.use { it.createStatement().use { statement ->
            statement.execute("CREATE ROLE $name LOGIN PASSWORD 'jpgmq-test'")
            try { statement.execute("CREATE DATABASE $name OWNER $name TEMPLATE template0") }
            catch (error: Throwable) { statement.execute("DROP ROLE $name"); throw error }
        } }
        try {
            val source=source(name,name)
            Jpgmq.initialize(source)
            source.connection.use { monitor ->
                println("JDK ${System.getProperty("java.version")}; PostgreSQL ${scalar(monitor,"SHOW server_version")}; records/writer=$records")
                println("durability="+scalar(monitor,"SELECT current_setting('fsync')||':'||current_setting('synchronous_commit')||':'||current_setting('full_page_writes')"))
                val warm=topic(source,"warm",8)
                source.connection.use { physical ->
                    val leased=leased(source,physical,Counters())
                    val input=List(128) { PublishRecord(ByteArray(256),byteArrayOf(it.toByte())) }
                    Publisher(leased,warm).publish(input)
                    AsyncPublisher(leased,warm).use { producer -> input.forEach { producer.submit(it) }; producer.shutdown() }
                }
                val lines=mutableListOf("mode,batch,partitions,payload_bytes,writers,records,msg_per_sec,p50_ms,p95_ms,commits,msg_per_commit,peak_producer_connections,wal_bytes_per_msg,lock_sample_pct,allocated_bytes_per_msg,gc_ms")
                for ((index,case) in listOf(Case(32,1,256,1),Case(256,8,256,1),Case(32,4,4096,1),Case(256,2,256,2)).withIndex()) {
                    for (mode in listOf("sync-single","sync-batch","async")) {
                        val topic=topic(source,"case_${index}_${mode.replace('-', '_')}",case.partitions)
                        val counters=Counters()
                        val physical=List(case.writers) { source.connection.apply { createStatement().use { it.execute("SET application_name='jpgmq-async-benchmark'") } } }
                        try {
                            val inputs=List(case.writers) { writer ->
                                val payload=ByteArray(case.payload).also(java.util.Random(41L+writer)::nextBytes)
                                List(records) { n -> PublishRecord(payload,ByteBuffer.allocate(8).putInt(writer).putInt(n).array(),partition=if(case.writers>1)writer else n%case.partitions) }
                            }
                            val gate=CompletableDeferred<Unit>()
                            val latencies=List(case.writers) { LongArray(records) }
                            val work=List(case.writers) { writer -> async(Dispatchers.IO) {
                                gate.await()
                                val ds=leased(source,physical[writer],counters)
                                if(mode=="async") {
                                    AsyncPublisher(ds,topic,AsyncPublisherConfig(maxBatchRecords=case.batch,linger=Duration.ofMillis(10))).use { producer ->
                                        val receipts=inputs[writer].mapIndexed { n,record ->
                                            val started=System.nanoTime()
                                            producer.submit(record).also { pending ->
                                                pending.result.invokeOnCompletion { latencies[writer][n]=System.nanoTime()-started }
                                            }
                                        }
                                        producer.shutdown(); receipts.forEach { it.await() }
                                    }
                                } else {
                                    val publisher=Publisher(ds,topic)
                                    val size=if(mode=="sync-single")1 else case.batch
                                    var offset=0
                                    for(batch in inputs[writer].chunked(size)) {
                                        val started=System.nanoTime(); publisher.publish(batch); val elapsed=System.nanoTime()-started
                                        repeat(batch.size) { latencies[writer][offset++]=elapsed }
                                    }
                                }
                                System.nanoTime()
                            } }
                            val wal=scalar(monitor,"SELECT pg_current_wal_insert_lsn()::text")
                            val allocated=allocatedBytes(); val gc=gcMillis(); val start=System.nanoTime()
                            gate.complete(Unit)
                            var samples=0; var locks=0
                            while(work.any { !it.isCompleted }) {
                                val waiting=scalar(monitor,"SELECT count(*) FROM pg_stat_activity WHERE datname=current_database() AND application_name='jpgmq-async-benchmark' AND wait_event_type='Lock'").toInt()
                                samples+=case.writers; locks+=waiting
                                delay(10)
                            }
                            val completed=work.awaitAll()
                            val elapsed=(completed.max()-start)/1e9
                            val total=records*case.writers
                            check(scalar(monitor,"SELECT count(*) FROM jpgmq.topic_${topic.id}").toInt()==total)
                            val walBytes=scalar(monitor,"SELECT pg_wal_lsn_diff(pg_current_wal_insert_lsn(),'$wal'::pg_lsn)").toDouble()
                            val measuredAllocation=allocatedBytes()-allocated
                            val sorted=latencies.flatMap { it.toList() }.sorted()
                            fun pct(fraction: Double)=sorted[((sorted.size-1)*fraction).toInt()]/1e6
                            val line=listOf(mode,case.batch,case.partitions,case.payload,case.writers,total,total/elapsed,pct(.5),pct(.95),counters.commits.get(),total.toDouble()/counters.commits.get(),counters.peak.get(),walBytes/total,100.0*locks/maxOf(1,samples),maxOf(0,measuredAllocation)/total,gcMillis()-gc).joinToString(",")
                            lines.add(line); println(line)
                        } finally { physical.forEach(Connection::close) }
                    }
                }
                val output=Path.of("build/benchmarks/async-publishing.csv")
                Files.createDirectories(output.parent); Files.write(output,lines)
            }
        } finally {
            admin.connection.use { it.createStatement().use { statement ->
                try { statement.execute("DROP DATABASE $name WITH (FORCE)") } finally { statement.execute("DROP ROLE $name") }
            } }
        }
    }

    private fun leased(source: DataSource, physical: Connection, counters: Counters): DataSource {
        val borrowed=AtomicBoolean()
        return object : DataSource by source {
            override fun getConnection(): Connection {
                check(borrowed.compareAndSet(false,true)) { "More than one connection used by a producer." }
                physical.autoCommit=true
                counters.peak.accumulateAndGet(counters.active.incrementAndGet(),::maxOf)
                val closed=AtomicBoolean()
                return object : Connection by physical {
                    override fun commit() { physical.commit(); counters.commits.incrementAndGet() }
                    override fun close() {
                        if(closed.compareAndSet(false,true)) {
                            try { physical.autoCommit=true } finally { counters.active.decrementAndGet(); borrowed.set(false) }
                        }
                    }
                }
            }
        }
    }
    private fun topic(source: DataSource,name: String,partitions: Int): Topic = source.connection.use { connection ->
        connection.autoCommit=false
        try { Jpgmq.createTopic(connection,TopicConfig(name,partitions)).also { connection.commit() } }
        catch(error: Throwable) { connection.rollback(); throw error }
    }
    private fun scalar(connection: Connection,sql: String): String = connection.createStatement().use { it.executeQuery(sql).use { rows -> check(rows.next()); rows.getString(1) } }
    private fun gcMillis()=ManagementFactory.getGarbageCollectorMXBeans().sumOf { maxOf(0,it.collectionTime) }
    private fun allocatedBytes(): Long {
        val bean=ManagementFactory.getThreadMXBean() as? com.sun.management.ThreadMXBean ?: return 0
        if(!bean.isThreadAllocatedMemorySupported || !bean.isThreadAllocatedMemoryEnabled)return 0
        return bean.getThreadAllocatedBytes(bean.allThreadIds).sumOf { maxOf(0,it) }
    }
    private fun source(database: String,userName: String)=PGSimpleDataSource().apply {
        setServerNames(arrayOf("127.0.0.1")); setPortNumbers(intArrayOf(System.getenv("JPGMQ_TEST_PORT")?.toInt()?:55432))
        databaseName=database; user=userName; password="jpgmq-test"; connectTimeout=5; socketTimeout=15
    }
}
