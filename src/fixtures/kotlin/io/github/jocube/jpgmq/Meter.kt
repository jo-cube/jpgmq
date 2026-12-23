package io.github.jocube.jpgmq

import java.io.InputStream
import java.io.OutputStream
import java.net.InetAddress
import java.net.Socket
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
