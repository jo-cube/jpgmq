package io.github.jocube.jpgmq

import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong

// Local, plaintext PostgreSQL only. Delay the response once per request burst.
// pgJDBC can pipeline BEGIN with its first query, yielding two ReadyForQuery frames in one turn.
internal class Delay(private val destination: Int, private val latencyMillis: Long = 1) : AutoCloseable {
    private val listener = ServerSocket(0, 16, InetAddress.getByName("127.0.0.1"))
    val port: Int get() = listener.localPort
    val replies = AtomicLong()
    private val acceptor = Thread.startVirtualThread {
        try {
            while (!listener.isClosed) {
                val client = listener.accept()
                Thread.startVirtualThread { forward(client) }
            }
        } catch (e: SocketException) {
            if (!listener.isClosed) throw e
        }
    }

    private fun forward(client: Socket) = client.use {
        Socket("127.0.0.1", destination).use { server ->
            server.tcpNoDelay = true
            client.tcpNoDelay = true
            val requested = AtomicBoolean()
            fun pump(from: Socket, to: Socket, request: Boolean) {
                val input = from.getInputStream()
                val output = to.getOutputStream()
                val buffer = ByteArray(32768)
                while (true) {
                    val n = input.read(buffer)
                    if (n < 0) break
                    if (request) requested.set(true)
                    else if (requested.getAndSet(false)) {
                        replies.incrementAndGet()
                        if (latencyMillis > 0) Thread.sleep(latencyMillis)
                    }
                    output.write(buffer, 0, n)
                }
            }
            val upstream = Thread.startVirtualThread {
                try { pump(client, server, true) }
                finally { if (!server.isClosed) server.shutdownOutput() }
            }
            pump(server, client, false)
            upstream.join(2000)
        }
    }

    override fun close() {
        listener.close()
        acceptor.join(2000)
    }
}
