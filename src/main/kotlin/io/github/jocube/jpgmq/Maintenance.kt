package io.github.jocube.jpgmq

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.delay
import kotlinx.coroutines.ensureActive
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import java.sql.Connection
import java.util.UUID
import java.util.concurrent.atomic.AtomicBoolean
import javax.sql.DataSource
import kotlin.coroutines.EmptyCoroutineContext

public class Maintenance internal constructor(dataSource: DataSource, scope: CoroutineScope?=null, private val intervalMillis: Long=5000) : AutoCloseable {
    private val lifecycle=SupervisorJob(scope?.coroutineContext?.get(Job))
    private val workerScope=CoroutineScope((scope?.coroutineContext?:EmptyCoroutineContext)+Dispatchers.IO+lifecycle)
    private val stopped=AtomicBoolean()
    private val connections=MaintenanceConnections(dataSource) { isRunning }
    private val source=connections.source()
    private val owner=UUID.randomUUID()
    private val logger=org.slf4j.LoggerFactory.getLogger(Maintenance::class.java)
    private var after=0L
    private val scanPartitions=mutableMapOf<Long,Int>()
    @Volatile public var lastFailure: Throwable?=null
        private set
    private var consecutiveFailures: Int=0
    @Volatile public var completedTasks: Long=0
        private set
    public val isRunning: Boolean get() = lifecycle.isActive && !stopped.get()
    private val worker: Job

    init {
        require(intervalMillis>0)
        lifecycle.ensureActive()
        worker=workerScope.launch {
            try {
                while(isActive) {
                    var progress=false
                    try { progress=runInterruptible { cycle() }; consecutiveFailures=0 }
                    catch(error: Exception) {
                        // Checkout or JDBC can fail with an ordinary exception when stopped.
                        if(!isRunning)break
                        if(error is CancellationException)throw error
                        report(error)
                        try { releaseOwned() } catch(cleanup: Exception) { error.addSuppressed(cleanup) }
                    }
                    val base=if(progress)minOf(intervalMillis,100) else intervalMillis
                    delay(maxOf(base,minOf(60000L,base*(1L shl minOf(maxOf(consecutiveFailures-1,0),4)))))
                }
            } finally {
                stopped.set(true); connections.abort()
                val interrupted=Thread.interrupted()
                try {
                    // Also covers a lost claim-commit reply: the token may never have returned.
                    releaseOwned()
                } catch(error: Exception) {
                    lastFailure=error
                    logger.warn("Maintenance claims will expire after shutdown cleanup failed.",error)
                } finally { if(interrupted)Thread.currentThread().interrupt(); lifecycle.cancel() }
            }
        }
    }

    private fun cycle(): Boolean {
        return Telemetry.measure("maintenance", root = true) { cycleWork() }
    }

    private fun cycleWork(): Boolean {
        var progress=false
        val plans=source.connection.use { connection ->
            val page=MaintenanceClaims.catalog(connection,after)
            after=if(page.size<8)0 else page.last().topic.id
            val discovered=page.map { item ->
                val partition=scanPartitions[item.topic.id]?:item.partition
                maintenancePlan(connection,item.topic,partition)
            }
            val needed=discovered.filter { it.needed }
            Telemetry.backlog(needed.size)
            if(needed.size>2)after=needed[1].topic.id
            val selected=needed.take(2)
            // A skipped needed topic has not consumed its probe. Advancing here can
            // repeatedly skip a partition while other work keeps that topic busy.
            discovered.filter { !it.needed || it in selected }.forEach { scanPartitions[it.topic.id]=it.nextPartition }
            selected
        }
        for(plan in plans) {
            val claim=transaction { MaintenanceClaims.claim(it,plan.topic.id,owner) }?:continue
            var failure: Throwable?=null
            var changed=false
            try {
                val work=connections.source(claim)
                fun step(action: ()->Unit) { transaction { MaintenanceClaims.renew(it,claim) }; action() }
                plan.window?.let { window -> step {
                    changed=Telemetry.measure("provision",plan.topic) { transaction(work) { StorageWindows.provision(it,plan.topic,window) } } || changed
                    changed=Telemetry.measure("rotate",plan.topic) { transaction(work) { StorageWindows.activate(it,plan.topic,window) } } || changed
                } }
                if(plan.compact) {
                    // Amortize discovery/claim pacing across bounded jobs, retaining each job's
                    // short transactions and renewing/fencing authority before every invocation.
                    val began=System.nanoTime()
                    var jobs=0
                    var bytes=0L
                    do {
                        var published: CompactionJob?=null
                        step { published=Compaction.compact(work,plan.topic) }
                        val job=published?:break
                        changed=true
                        jobs++
                        bytes+=job.sourceBytes
                    } while(jobs<8 && bytes<32L*1024*1024 && System.nanoTime()-began<250_000_000 &&
                        !stopped.get() && lifecycle.isActive)
                }
                if(plan.reclaim)step { changed=Retention.reclaim(work,plan.topic) || changed }
                plan.expirePartition?.let { partition -> step { changed=TombstoneExpiration.expire(work,plan.topic,partition)>0 || changed } }
                if(plan.prune)step { changed=Telemetry.measure("prune",plan.topic) {
                    transaction(work) { WindowMetadata.prune(it,plan.topic) }.also { count -> it?.work=count.toLong() }
                }>0 || changed }
                progress=progress || changed
                completedTasks++
            } catch(error: Throwable) {
                failure=error
                if(error !is Exception)throw error
                if(!stopped.get() && lifecycle.isActive)report(error)
            } finally {
                if(!stopped.get() && lifecycle.isActive) {
                    try { transaction { MaintenanceClaims.finish(it,claim,plan.nextPartition,failure,intervalMillis,changed) } }
                    catch(error: Exception) {
                        if(!stopped.get() && lifecycle.isActive) {
                            report(error)
                            try { releaseOwned() } catch(cleanup: Exception) { error.addSuppressed(cleanup) }
                        }
                    }
                }
            }
            if(stopped.get() || !lifecycle.isActive)return progress
        }
        return progress
    }

    private fun report(error: Throwable) {
        Telemetry.maintenanceFailure(error)
        lastFailure=error
        consecutiveFailures=minOf(consecutiveFailures.toLong()+1,Int.MAX_VALUE.toLong()).toInt()
        logger.warn("Storage maintenance failed; bounded retry will back off.",error)
    }

    private fun releaseOwned() { transaction(connections.source(cleanup=true)) { MaintenanceClaims.releaseOwner(it,owner) } }

    private fun <T> transaction(ds: DataSource=source, action: (Connection)->T): T = ds.connection.use { connection ->
        connection.transactionIsolation=Connection.TRANSACTION_READ_COMMITTED
        connection.autoCommit=false
        try { action(connection).also { connection.commit() } }
        catch(error: Throwable) { try { connection.rollback() } catch(rollback: Throwable) { error.addSuppressed(rollback) }; throw error }
    }

    override fun close() {
        if(stopped.compareAndSet(false,true)) { lifecycle.cancel(); connections.abort() }
        runBlocking { worker.join() }
    }
}
