package io.github.jocube.jpgmq

import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicLong
import javax.net.SocketFactory

// Count request/response turns, including any driver housekeeping on a measured connection.
// A request may span many writes. The first subsequent read starts one response.
internal class Meter : SocketFactory() {
    companion object { val trips = AtomicLong(); val phase = ThreadLocal<AtomicLong>() }

    override fun createSocket(): Socket = MeasuredSocket()

    private class MeasuredSocket : Socket() {
        private var pending = false
        override fun getOutputStream(): OutputStream = object : OutputStream() {
            val raw = super@MeasuredSocket.getOutputStream()
            override fun write(b: Int) { pending = true; raw.write(b) }
            override fun write(b: ByteArray, off: Int, len: Int) { pending = true; raw.write(b, off, len) }
            override fun flush() = raw.flush()
            override fun close() = raw.close()
        }

        override fun getInputStream(): InputStream = object : InputStream() {
            val raw = super@MeasuredSocket.getInputStream()
            fun turn() { if (pending) { trips.incrementAndGet(); phase.get()?.incrementAndGet() }; pending = false }
            override fun read(): Int { turn(); return raw.read() }
            override fun read(b: ByteArray, off: Int, len: Int): Int { turn(); return raw.read(b, off, len) }
            override fun available(): Int = raw.available()
            override fun close() = raw.close()
        }
    }

    override fun createSocket(h: String, p: Int): Socket = error("Use unconnected sockets")
    override fun createSocket(h: InetAddress, p: Int): Socket = error("Use unconnected sockets")
    override fun createSocket(h: String, p: Int, a: InetAddress, l: Int): Socket = error("Use unconnected sockets")
    override fun createSocket(h: InetAddress, p: Int, a: InetAddress, l: Int): Socket = error("Use unconnected sockets")
}

// Local, plaintext PostgreSQL only. Delay the response once per request burst.
// pgJDBC can pipeline BEGIN with its first query, yielding two ReadyForQuery frames in one turn.
internal class Delay(private val destination: Int) : AutoCloseable {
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
                        Thread.sleep(1)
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
