package io.github.jocube.jpgmq

import java.io.IOException
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger

/** One pump per direction. The request pump owns the upstream socket, so it
 * can still deliver a request after the client has seen a disconnect. */
internal class FaultProxy(private val upstream: Int) : AutoCloseable {
    private val server = ServerSocket(0, 50, InetAddress.getByName("127.0.0.1"))
    val port: Int = server.localPort
    private val pumps = Executors.newVirtualThreadPerTaskExecutor()
    private val requests = AtomicInteger()
    val traffic = java.util.concurrent.Semaphore(0)
    private val replies = AtomicInteger()
    val lostRequests = AtomicInteger()
    val lostReplies = AtomicInteger()
    val late = AtomicInteger()
    private val cancel = CountDownLatch(1)
    val newSocket = CountDownLatch(1)
    val resume = CountDownLatch(1)
    @Volatile var silent = false
    @Volatile var delayMillis = 0L
    @Volatile var holdUntilCancel = false
    @Volatile var dropReplies = false
    @Volatile var enabled = false

    private val listener = Thread.startVirtualThread {
        while (!server.isClosed) {
            val client = try { server.accept() } catch (_: IOException) { break }
            // With one pooled connection the next socket is pgJDBC's cancel request.
            if (holdUntilCancel) cancel.countDown()
            pumps.execute {
                client.use {
                    try {
                        if (silent) {
                            newSocket.countDown()
                            resume.pass()
                            return@execute
                        }
                        if (delayMillis > 0) Thread.sleep(delayMillis)
                        Socket("127.0.0.1", upstream).use { db ->
                            db.tcpNoDelay = true
                            client.tcpNoDelay = true
                            pumps.execute { pump(db, client, reply = true) }
                            pump(client, db, reply = false)
                        }
                    } catch (_: IOException) { /* disconnected */ }
                }
            }
        }
    }

    private fun pump(from: Socket, to: Socket, reply: Boolean) {
        try {
            val buffer = ByteArray(65536)
            val input = from.getInputStream()
            val output = to.getOutputStream()
            while (true) {
                val count = input.read(buffer)
                if (count < 0) return
                if (reply && delayMillis > 0) Thread.sleep(delayMillis)
                if (reply && holdUntilCancel) cancel.pass()
                if (reply && dropReplies) continue
                if (enabled && reply && replies.incrementAndGet() % 157 == 0) {
                    lostReplies.incrementAndGet()
                    return
                }
                if (enabled && !reply) {
                    traffic.release()
                    when (requests.incrementAndGet() % 211) {
                        50 -> {
                            lostRequests.incrementAndGet()
                            return
                        }
                        150 -> {
                            from.close()
                            Thread.sleep(60)
                            output.write(buffer, 0, count)
                            late.incrementAndGet()
                            Thread.sleep(50)
                            return
                        }
                    }
                }
                output.write(buffer, 0, count)
            }
        } catch (_: IOException) {
            // The peer or the other pump closed the stream.
        } finally {
            if (reply) to.close()
        }
    }

    override fun close() {
        resume.countDown()
        cancel.countDown()
        server.close()
        listener.join()
        pumps.close()
    }
}
