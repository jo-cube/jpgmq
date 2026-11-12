package jpgmq

import com.zaxxer.hikari.HikariConfig
import com.zaxxer.hikari.HikariDataSource
import kotlinx.coroutines.runBlocking
import java.sql.Connection
import java.time.Duration
import javax.sql.DataSource

// The disposable fixture is launcher-only. runApplication needs only the caller's DataSource.
object AcceptanceExample {
    @JvmStatic fun main(args: Array<String>) {
        require(args.isEmpty())
        BenchmarkDatabase().use { database ->
            HikariDataSource(HikariConfig().apply {
                dataSource=database.source;maximumPoolSize=8;connectionTimeout=2000;validationTimeout=1000
            }).use(::runApplication)
        }
        println("Public lifecycle, publish, restart/replay, reset, latest, and bootstrap examples passed.")
    }

    fun runApplication(dataSource: DataSource): Unit = runBlocking {
        Jpgmq.start(dataSource).use {
            val events=transaction(dataSource) { Jpgmq.createTopic(it,TopicConfig("example-events",2,retention=Duration.ofDays(7))) }
            Publisher(dataSource,events).publish(listOf(record("one"),record("two")))
            AsyncPublisher(dataSource,events).use { publisher ->
                val pending=listOf("three","four","five").map { publisher.submit(record(it)) }
                publisher.flush();check(pending.map { it.await() }.size==3)
            }
            val group=GroupConfig("example-workers",InitialOffset.EARLIEST)
            Consumer(dataSource,events,group).use { consumer ->
                check(consumer.poll(wait=Duration.ZERO).records.size==5)
                // Simulated processing interruption: no commit, so close leaves work replayable.
            }
            val replayed=mutableSetOf<String>()
            Consumer(dataSource,events,group).use { consumer ->
                val batch=consumer.poll(wait=Duration.ZERO)
                batch.records.forEach { replayed.add(String(it.value!!)) }
                consumer.commit(batch)
            }
            check(replayed==setOf("one","two","three","four","five"))
            Consumer(dataSource,events,group).use { check(it.poll(wait=Duration.ZERO).records.isEmpty()) }
            // Explicit recovery can replay or deliberately skip history, after every affected owner stops.
            val reset=transaction(dataSource) { Jpgmq.resetOffsets(it,group.name,setOf(0,1),InitialOffset.LATEST) }
            check(reset.values.sum()==5L)
            Consumer(dataSource,events,GroupConfig("example-latest")).use { consumer ->
                check(consumer.poll(wait=Duration.ZERO).records.isEmpty())
                Publisher(dataSource,events).publish(record("new"))
                val batch=consumer.poll(wait=Duration.ZERO);check(String(batch.records.single().value!!)=="new")
                consumer.commit(batch)
            }
            val state=transaction(dataSource) { Jpgmq.createTopic(it,TopicConfig("example-state",2,true,Duration.ofDays(7))) }
            Publisher(dataSource,state).publish(listOf(record("A","a"),record("B","b"),record(null,"a"),record("B2","b"),record("A2","a")))
            val materialized=mutableMapOf<Pair<Int,String>,String>() // Explicitly empty for a fresh rebuild.
            Consumer.bootstrap(dataSource,state,GroupConfig("example-materialization")).use { consumer ->
                consumer.renewBootstrap() // Needed periodically only if rebuilding can exceed one hour.
                do {
                    val batch=consumer.poll(maxRecords=2,wait=Duration.ZERO)
                    batch.records.forEach { record ->
                        val key=record.partition to String(record.key!!)
                        if(record.value==null)materialized.remove(key) else materialized[key]=String(record.value)
                    }
                    consumer.commit(batch) // Includes record-empty completion proofs.
                    val progress=consumer.bootstrapProgress()
                } while(progress.size!=state.config.partitionCount || progress.values.any { !it.complete })
            }
            check(materialized.values.toSet()==setOf("A2","B2"))
            // resumeBootstrap is appropriate only when the acknowledged external state actually survives.
            Consumer.resumeBootstrap(dataSource,state,GroupConfig("example-materialization")).use {
                check(it.poll(wait=Duration.ZERO).records.isEmpty())
            }
        }
    }

    private fun record(value: String?,key: String?=null)=PublishRecord(value?.toByteArray(),key?.toByteArray())
    private fun <T> transaction(source: DataSource,action: (Connection)->T): T = source.connection.use { connection ->
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } }
        catch(error: Throwable) { try { connection.rollback() } catch(rollback: Throwable) { error.addSuppressed(rollback) };throw error }
    }
}
